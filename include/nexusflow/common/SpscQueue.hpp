#ifndef NEXUSFLOW_COMMON_SPSC_QUEUE_HPP
#define NEXUSFLOW_COMMON_SPSC_QUEUE_HPP

#include <nexusflow/common/ConcurrentQueue.hpp>
#include <nexusflow/common/Optional.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
#include <intrin.h>    // _mm_pause()
#endif

namespace nexusflow {

/**
 * @class SpscQueue
 * @brief Bounded single-producer / single-consumer queue used for graph edges.
 *
 * Every edge of a pipeline has exactly one producer (the upstream module's
 * worker thread) and one consumer (the downstream module's worker thread), so
 * the per-edge queue can use a lock-free ring buffer instead of taking a mutex
 * on every push/pop. Only the blocking paths (a full queue or an empty queue)
 * touch the mutex and the condition variables, so idle workers still sleep
 * instead of busy-spinning.
 *
 * The push side is the fast path: a producer stores the item and publishes the
 * new tail with a release store. The consumer only has to notice that tail from
 * a back-off loop before it takes the wait lock, and the producer publishes to
 * the consumer the same way. The wake-up handshake therefore goes through one
 * release store / acquire load instead of two independent relaxed flags, which
 * is what a partially ordered relaxed flag pair cannot guarantee on x86.
 *
 * A non-positive capacity falls back to ConcurrentQueue, which keeps the
 * unbounded case (-1) and its exact semantics. The ring recycles slots as soon
 * as the consumer has moved the head, so a bounded capacity N needs exactly
 * N * sizeof(T) bytes and never grows.
 *
 * A waiting thread announces itself under the wait mutex *before* it checks the
 * queue one last time, and the fast path takes that same mutex after it has
 * published the item and before it notifies. A notification can therefore never
 * slip into the window between the waiter's last check and its actual wait.
 *
 * Announcing is a store followed by a load of the ring index, and waking is a
 * store of that index followed by a load of the flag: a store-buffer (Dekker)
 * handshake, which is only correct when both sides put a StoreLoad barrier
 * between their own store and their own load. The waiter's barrier is the
 * seq_cst store of the flag (an xchg on x86), the fast path's barrier is the
 * seq_cst store of the ring index it publishes anyway (also an xchg on x86,
 * on a line the producer/consumer already owns). Without that barrier the fast
 * path may read a stale "nobody is waiting" while the waiter's "I am waiting"
 * store is still in its store buffer, and the item stays in the ring with both
 * threads asleep.
 *
 * The hot indices are padded to a full cache line each: head is written by the
 * consumer and tail by the producer, so letting them share a line would make
 * every message invalidate the other core's copy (false sharing) and the
 * lock-free ring would lose against a mutex-protected deque. The pushed/popped
 * statistics are not counted separately for the same reason -- they *are* the
 * two indices, which is exact because a successful push/pop moves the
 * respective index by one.
 *
 * @tparam T The type of elements stored in the queue.
 */
template <typename T>
class SpscQueue {
public:
    /**
     * @brief Snapshot of the queue size and its lifetime counters.
     */
    struct QueueCounters {
        std::size_t size          = 0;
        std::size_t capacity      = 0;    // 0 means unbounded
        std::size_t highWaterMark = 0;    // Conservative peak estimate under concurrent push/pop.
        std::uint64_t pushed      = 0;
        std::uint64_t popped      = 0;
        std::uint64_t discardedTotal = 0;
    };

    /**
     * @brief Constructs the queue.
     * @param capacity The maximum capacity. A value of -1 (default) means
     *        unbounded; other non-positive values are treated the same way.
     */
    explicit SpscQueue(int capacity = -1) : m_capacity(capacity) {
        if (capacity <= 0) {
            m_fallback.reset(new ConcurrentQueue<T>(-1));
            return;
        }
        m_slotCount = static_cast<std::size_t>(capacity);
        // A power-of-two capacity lets the hot path mask instead of taking a
        // runtime modulo, which compiles to a 30-40 cycle divide.
        m_powerOfTwo = (m_slotCount & (m_slotCount - 1)) == 0;
        m_slotMask   = m_slotCount - 1;
        m_slots.reset(new Slot[m_slotCount]);
        // Slots start free. Zero is the free sentinel: a published item is always
        // tagged with a non-zero generation (tail + 1), so a freed slot can
        // never look live to a producer that still holds an old head. (The old
        // scheme tagged a consumed slot with head + capacity, which is exactly
        // the live tag head + 1 at capacity 1, so the producer could evict the
        // already-consumed slot a second time and wedge the queue.)
        for (std::size_t index = 0; index < m_slotCount; ++index) {
            m_slots[index].seq.store(0, std::memory_order_relaxed);
            m_slots[index].claim.store(kClaimNone, std::memory_order_relaxed);
        }
    }

    ~SpscQueue() {
        if (m_fallback || !m_slots) {
            return;
        }
        const std::size_t head = m_head.load(std::memory_order_relaxed);
        const std::size_t tail = m_tail.load(std::memory_order_relaxed);
        for (std::size_t index = head; index != tail; ++index) {
            ElementAt(SlotIndex(index))->~T();
        }
    }

    SpscQueue(const SpscQueue&)            = delete;
    SpscQueue& operator=(const SpscQueue&) = delete;

    /**
     * @brief Pushes an item (blocking while the queue is full).
     * @return false when the queue has been shut down.
     */
    bool push(T&& item) {
        if (m_fallback) {
            return m_fallback->push(std::move(item));
        }
        if (m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        // A producer waiting for space is parked on m_condNotFull, which only a
        // consumer wakes. A pipeline that stops its workers while one of them is
        // blocked on a full edge has no consumer left to do that, so the waiter
        // must find the shutdown flag itself. Reading it there costs a second
        // relaxed load only after the first one has already failed, not a locked
        // read-modify-write on every message.
        if (m_producerWaiting.load(std::memory_order_relaxed) && m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        // Local edge: the consumer is this very thread, so there is nobody to
        // wake and nobody to wait for. A full local queue is a caller bug (the
        // pool checks the room first); report it as a refused push rather than
        // parking a thread whose consumer can never run.
        if (m_localMode) {
            return PutIfSpace(item);
        }
        if (PutIfSpace(item)) {
            WakeConsumer();
            return true;
        }
        // The item is still alive here: PutIfSpace() only moves once it takes a
        // free slot. The producer therefore retries the very same object after
        // every wake-up instead of re-publishing a moved-from one.
        const int spun = SpinAttempt([this, &item](int tick) { return PutIfSpace(item, (tick & kSpinRefreshMask) == 0); },
                                     [this]() { return m_head.load(std::memory_order_acquire); }, m_producerSpinBudgetMicros);
        if (spun > 0) {
            WakeConsumer();
            return true;
        }
        if (spun < 0) {
            return false;
        }
        std::unique_lock<std::mutex> lock(m_waitMutex);
        // seq_cst, not release: this store must be globally visible before the
        // last PutIfSpace() below reads the tail, see the class comment.
        m_producerWaiting.store(true, std::memory_order_seq_cst);
        for (;;) {
            if (PutIfSpace(item)) {
                m_producerWaiting.store(false, std::memory_order_relaxed);
                // The consumer may be asleep on this very lock; notify while
                // holding it, the waiter re-checks after it acquires the lock.
                m_condNotEmpty.notify_one();
                return true;
            }
            if (m_shutdown.load(std::memory_order_relaxed)) {
                m_producerWaiting.store(false, std::memory_order_relaxed);
                return false;
            }
            // Bounded, not a plain wait(): a producer parked on a full queue has
            // to come back regularly. A consumer that stopped without notifying
            // would otherwise strand it here forever, and the pipeline stop path
            // could never join the worker. shutdown() also wakes this wait, but
            // only once the stop path gets far enough to close the queue -- which
            // it cannot do while this producer is still inside push().
            m_condNotFull.wait_for(lock, std::chrono::milliseconds(kParkTimeoutMs));
        }
    }

    /**
     * @brief Pushes an item (lvalue reference overload).
     */
    bool push(const T& item) {
        T temp = item;
        return push(std::move(temp));
    }

    /**
     * @brief Marks both ends as running on the same thread (pooled modules).
     * @details Only the pool may call this, before any worker thread starts, and
     * only for an edge whose producer and consumer it is about to place on one
     * slot. A same-thread edge needs no publication barrier and no wake-up: the
     * seq_cst stores in PutIfSpace()/PopIfAvailable() cost a locked instruction
     * each on x86, which was ¾? 21% of the pooled profile. Must never be enabled
     * for an edge that can be touched by two threads.
     */
    void SetLocalMode(bool enabled) { m_localMode = enabled; }

    /**
     * @brief Arms overwrite-oldest mode. Must be set before any worker starts.
     *
     * @details In this mode the producer evicts the oldest buffered item when a
     * push finds no room (see pushEvictOldest()), and the consumer claims each
     * slot it reads so a concurrent eviction can never tear the item it is
     * copying. The claim costs one compare-exchange per pop, which is why the
     * mode stays off on the default kBlock path.
     */
    void SetOverwriteOldest(bool enabled) { m_overwriteOldest = enabled; }

    /// Whether overwrite-oldest mode is armed (see SetOverwriteOldest()).
    bool IsOverwriteOldest() const { return m_overwriteOldest; }

    /**
     * @brief Pushes an item, evicting the oldest buffered one when the queue is full.
     *
     * @details The evicted item is charged to discardedTotal (an edge-level count;
     * it was pushed but no consumer ever popped it), and the new item takes its
     * place, so a slow consumer always ends up with the newest frames. Only the
     * producer thread may call this, and only after SetOverwriteOldest(true).
     * @return false only when the queue has been shut down.
     */
    bool pushEvictOldest(T&& item, bool* evicted = nullptr) {
        if (evicted != nullptr) {
            *evicted = false;
        }
        if (m_fallback) {
            return m_fallback->pushEvictOldest(std::move(item));
        }
        if (m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        if (m_producerWaiting.load(std::memory_order_relaxed) && m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        if (!m_overwriteOldest) {
            // Without the consumer-side claim an eviction could tear a slot that
            // the consumer is copying. Fall back to the blocking push so a caller
            // that forgot to arm the mode gets back-pressure, not corruption.
            return push(std::move(item));
        }
        if (!PutEvictOldest(item, evicted)) {
            return false;
        }
        if (!m_localMode) {
            WakeConsumer();
        }
        return true;
    }

    bool pushEvictOldest(const T& item) {
        T temp = item;
        return pushEvictOldest(std::move(temp));
    }

    /// Copying form that also reports whether a buffered item was evicted.
    bool pushEvictOldest(const T& item, bool* evicted) {
        T temp = item;
        return pushEvictOldest(std::move(temp), evicted);
    }

    /**
     * @brief Tries to push an item, waiting up to the given timeout.
     * @return false when the queue stayed full or has been shut down.
     */
    template <class Rep, class Per>
    bool pushFor(T&& item, const std::chrono::duration<Rep, Per>& timeout) {
        if (m_fallback) {
            return m_fallback->pushFor(std::move(item), timeout);
        }
        if (m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        if (m_producerWaiting.load(std::memory_order_relaxed) && m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        // Local edge: the consumer is this very thread, so there is nobody to
        // wake and nobody to wait for. A full local queue is a caller bug (the
        // pool checks the room first); report it as a refused push rather than
        // parking a thread whose consumer can never run.
        if (m_localMode) {
            return PutIfSpace(item);
        }
        if (PutIfSpace(item)) {
            WakeConsumer();
            return true;
        }
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        // The spin comes out of the caller's timeout, not on top of it, and it is
        // skipped entirely when the timeout is shorter than the spin budget, so a
        // short timeout is never stretched into a long busy wait.
        const int spun = timeout < std::chrono::microseconds(m_producerSpinBudgetMicros)
                             ? 0
                             : SpinAttempt([this, &item](int tick) { return PutIfSpace(item, (tick & kSpinRefreshMask) == 0); },
                                           [this]() { return m_head.load(std::memory_order_acquire); }, m_producerSpinBudgetMicros);
        if (spun > 0) {
            WakeConsumer();
            return true;
        }
        if (spun < 0) {
            return false;
        }
        std::unique_lock<std::mutex> lock(m_waitMutex);
        // seq_cst, not release: this store must be globally visible before the
        // last PutIfSpace() below reads the tail, see the class comment.
        m_producerWaiting.store(true, std::memory_order_seq_cst);
        for (;;) {
            if (PutIfSpace(item)) {
                m_producerWaiting.store(false, std::memory_order_relaxed);
                m_condNotEmpty.notify_one();
                return true;
            }
            if (m_shutdown.load(std::memory_order_relaxed)) {
                m_producerWaiting.store(false, std::memory_order_relaxed);
                return false;
            }
            if (m_condNotFull.wait_until(lock, deadline) == std::cv_status::timeout) {
                const bool pushed = PutIfSpace(item);
                m_producerWaiting.store(false, std::memory_order_relaxed);
                if (pushed) {
                    m_condNotEmpty.notify_one();
                }
                return pushed;
            }
        }
    }

    template <class Rep, class Per>
    bool pushFor(const T& item, const std::chrono::duration<Rep, Per>& timeout) {
        T temp = item;
        return pushFor(std::move(temp), timeout);
    }

    /**
     * @brief Tries to push an item without blocking.
     * @return false when the queue was full or has been shut down.
     */
    bool tryPush(T&& item) {
        if (m_fallback) {
            return m_fallback->tryPush(std::move(item));
        }
        if (m_shutdown.load(std::memory_order_relaxed)) {
            return false;
        }
        if (!PutIfSpace(item)) {
            return false;
        }
        WakeConsumer();
        return true;
    }

    bool tryPush(const T& item) {
        T temp = item;
        return tryPush(std::move(temp));
    }

    /**
     * @brief Waits for and pops an item (blocking while the queue is empty).
     * Items already queued are still popped after shutdown; false is returned
     * once the queue is empty and shut down.
     */
    bool waitAndPop(T& itemRef) {
        if (m_fallback) {
            return m_fallback->waitAndPop(itemRef);
        }
        if (PopIfAvailable(itemRef)) {
            WakeProducer();
            return true;
        }
        const int spun = SpinAttempt([this, &itemRef](int) { return PopIfAvailable(itemRef); },
                                     [this]() { return m_tail.load(std::memory_order_acquire); }, m_consumerSpinBudgetMicros);
        if (spun > 0) {
            WakeProducer();
            return true;
        }
        if (spun < 0) {
            return false;
        }
        std::unique_lock<std::mutex> lock(m_waitMutex);
        // seq_cst, not release: this store must be globally visible before the
        // last PopIfAvailable() below reads the tail, see the class comment.
        m_consumerWaiting.store(true, std::memory_order_seq_cst);
        for (;;) {
            if (PopIfAvailable(itemRef)) {
                m_consumerWaiting.store(false, std::memory_order_relaxed);
                m_condNotFull.notify_one();
                return true;
            }
            if (m_shutdown.load(std::memory_order_acquire)) {
                m_consumerWaiting.store(false, std::memory_order_relaxed);
                return false;
            }
            // Bounded, not a plain wait(): a consumer that parks here must still
            // come back regularly. Otherwise a lost wake-up (or a producer that
            // stopped without notifying) strands the consumer forever, and the
            // pipeline stop path can never join it. The re-check above runs on
            // every wake-up, so a spurious return only costs one extra poll.
            m_condNotEmpty.wait_for(lock, std::chrono::milliseconds(kParkTimeoutMs));
        }
    }

    /**
     * @brief Waits for and pops an item, up to the given timeout.
     * @return false on timeout, or when the queue is empty and shut down.
     */
    template <class Rep, class Per>
    bool waitAndPopFor(T& itemRef, const std::chrono::duration<Rep, Per>& timeout) {
        if (m_fallback) {
            return m_fallback->waitAndPopFor(itemRef, timeout);
        }
        if (PopIfAvailable(itemRef)) {
            WakeProducer();
            return true;
        }
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        // The spin comes out of the caller's timeout, not on top of it, and it is
        // skipped entirely when the timeout is shorter than the spin budget.
        const int spun = timeout < std::chrono::microseconds(m_consumerSpinBudgetMicros)
                             ? 0
                             : SpinAttempt([this, &itemRef](int) { return PopIfAvailable(itemRef); },
                                           [this]() { return m_tail.load(std::memory_order_acquire); }, m_consumerSpinBudgetMicros);
        if (spun > 0) {
            WakeProducer();
            return true;
        }
        if (spun < 0) {
            return false;
        }
        std::unique_lock<std::mutex> lock(m_waitMutex);
        // seq_cst, not release: this store must be globally visible before the
        // last PopIfAvailable() below reads the tail, see the class comment.
        m_consumerWaiting.store(true, std::memory_order_seq_cst);
        for (;;) {
            if (PopIfAvailable(itemRef)) {
                m_consumerWaiting.store(false, std::memory_order_relaxed);
                m_condNotFull.notify_one();
                return true;
            }
            if (m_shutdown.load(std::memory_order_acquire)) {
                m_consumerWaiting.store(false, std::memory_order_relaxed);
                return false;
            }
            if (m_condNotEmpty.wait_until(lock, deadline) == std::cv_status::timeout) {
                const bool popped = PopIfAvailable(itemRef);
                m_consumerWaiting.store(false, std::memory_order_relaxed);
                if (popped) {
                    m_condNotFull.notify_one();
                }
                return popped;
            }
        }
    }

    /**
     * @brief Tries to pop an item without blocking.
     * @return An Optional holding the item, or nullOpt when the queue is empty.
     */
    Optional<T> tryPop() {
        if (m_fallback) {
            return m_fallback->tryPop();
        }
        T item;
        if (!PopIfAvailable(item)) {
            return nullOpt;
        }
        WakeProducer();
        return Optional<T>(std::move(item));
    }

    /**
     * @brief Tries to pop an item without blocking.
     */
    bool tryPop(T& itemRef) {
        if (m_fallback) {
            return m_fallback->tryPop(itemRef);
        }
        if (!PopIfAvailable(itemRef)) {
            return false;
        }
        if (!m_localMode) {
            WakeProducer();
        }
        return true;
    }

    /**
     * @brief Shuts the queue down and wakes all waiting threads.
     * @details Both sides are woken: a producer that is parked on a full queue
     * would otherwise wait for a consumer that has already left its loop.
     */
    void shutdown() {
        if (m_fallback) {
            m_fallback->shutdown();
            return;
        }
        m_shutdown.store(true, std::memory_order_release);
        {
            // Pairs with the producers/consumers that announce themselves under
            // the same lock: once it is released here, every waiter that already
            // holds the lock has seen the flag, and the notify below reaches it.
            std::lock_guard<std::mutex> lock(m_waitMutex);
        }
        m_condNotEmpty.notify_all();
        m_condNotFull.notify_all();
    }

    /**
     * @brief Destroys whatever is still buffered, counting it as discarded.
     * @details Only safe while no thread is using the queue: Pipeline::Cancel()
     * calls it once every worker has been joined. The shut-down state is left
     * alone, so this throws the backlog away without reopening the queue.
     *
     * The destroyed messages are charged to discardedTotal and to neither
     * pushedTotal nor poppedTotal, which is what keeps
     * pushed == popped + size + discarded true across any number of clears.
     */
    void clear() {
        if (m_fallback) {
            m_fallback->clear();
            return;
        }
        std::lock_guard<std::mutex> lock(m_waitMutex);
        DiscardBufferedLocked();
    }

    /**
     * @brief Reopens a shut-down queue so the owning pipeline can start again.
     * @details Only safe while no thread is using the queue (Pipeline calls this
     * before it starts its workers). Whatever was still queued is discarded
     * through the same path as clear(): a shut-down queue is closed at teardown,
     * where anything left over is lost, and delivering it to a new run would
     * report stale work.
     */
    void restart() {
        if (m_fallback) {
            m_fallback->restart();
            return;
        }
        std::lock_guard<std::mutex> lock(m_waitMutex);
        DiscardBufferedLocked();
        m_shutdown.store(false, std::memory_order_release);
        m_consumerWaiting.store(false, std::memory_order_release);
        m_producerWaiting.store(false, std::memory_order_release);
        // A new run re-evaluates the pool mapping; a stale local bit would keep
        // relaxed ordering and skip wakeups after the edge became cross-thread.
        m_localMode = false;
        // A new run starts from the saturated assumption again; an idle run
        // settles back to the idle budget on its first timed-out spin.
        m_producerSpinBudgetMicros = kSpinBudgetBusyMicros;
        m_consumerSpinBudgetMicros = kSpinBudgetBusyMicros;
    }

    /**
     * @brief Checks whether the queue was shut down.
     * @details A shut-down queue rejects pushes but still hands out what it
     * already holds, so a consumer uses this to tell "nothing will ever arrive
     * again" from "temporarily empty".
     */
    bool isShutdown() const {
        if (m_fallback) {
            return m_fallback->isShutdown();
        }
        return m_shutdown.load(std::memory_order_acquire);
    }

    /**
     * @brief Checks if the queue is currently empty (approximate under racing).
     */
    bool isEmpty() const { return getSize() == 0; }

    /**
     * @brief Returns the current number of queued items.
     */
    std::size_t getSize() const {
        if (m_fallback) {
            return m_fallback->getSize();
        }
        // The two indices are published by different threads, so a sample can
        // see a newer head than tail. The counters only ever grow, so retrying
        // is enough to keep the result sane instead of returning a huge wrap.
        for (int attempt = 0; attempt < 4; ++attempt) {
            const std::size_t head = m_head.load(std::memory_order_acquire);
            const std::size_t tail = m_tail.load(std::memory_order_acquire);
            if (tail >= head) {
                return tail - head;
            }
        }
        return 0;
    }

    /**
     * @brief Waits until the consumer has taken everything that was pushed.
     * @details The caller must already have joined every producer of this edge,
     * so an empty queue is the only state this can end in; the wait has no
     * deadline on purpose, because a deadline would turn "the consumer is slow"
     * into "the drain gave up and left work behind". It reports as soon as the
     * queue is empty, so the usual use is "stop the producer, then wait for the
     * consumer to catch up". A shut-down queue is still waited on: shutdown()
     * only rejects further pushes, and the consumer keeps popping what is
     * buffered.
     */
    void waitUntilEmpty() {
        if (m_fallback) {
            while (!m_fallback->isEmpty()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            return;
        }
        for (;;) {
            if (getSize() == 0) {
                return;
            }
            // The consumer holds the wake-up lock while it checks for work, so a
            // short wait here either sees the next pop or simply re-checks.
            std::unique_lock<std::mutex> lock(m_waitMutex);
            m_condNotFull.wait_for(lock, std::chrono::milliseconds(1));
        }
    }

    /**
     * @brief Whether a consumer is currently blocked inside waitAndPop().
     * @details Callers that would otherwise sleep and poll the queue (a source
     * module that produced nothing waits for its edge to get room) use this to
     * tell an edge whose consumer will wake them from one whose consumer only
     * looks at the queue now and then -- in the latter case nothing will ever
     * signal, so the caller has to fall back to a timed wait.
     */
    bool isEventDriven() const {
        if (m_fallback) {
            return false;
        }
        return m_consumerWaiting.load(std::memory_order_seq_cst);
    }

    /**
     * @brief Waits until the queue has room for another item, or the timeout ends.
     * @details The producer-side counterpart of waitUntilEmpty(): it is for a
     * thread that is neither pushing nor popping but only wants to know when it
     * may produce again. It spins while the consumer is making progress, parks on
     * the consumer's wake-up path, and re-checks the shutdown flag on every poll,
     * so a queued wait never outlives teardown.
     * @return true when there is room (or the queue is empty); false on timeout.
     */
    template <class Rep, class Per>
    bool waitForRoom(const std::chrono::duration<Rep, Per>& timeout) {
        if (m_fallback) {
            const auto fallbackDeadline = std::chrono::steady_clock::now() + timeout;
            while (getSize() >= static_cast<std::size_t>(m_capacity)) {
                if (m_fallback->isShutdown() || std::chrono::steady_clock::now() >= fallbackDeadline) {
                    return false;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            return true;
        }
        if (!Full()) {
            return true;
        }
        const int spun = SpinAttempt([this](int) { return !Full(); },
                                     [this]() { return m_head.load(std::memory_order_acquire); }, m_producerSpinBudgetMicros);
        if (spun > 0) {
            return true;
        }
        if (spun < 0) {
            return false;
        }
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        std::unique_lock<std::mutex> lock(m_waitMutex);
        // Raise the flag *before* re-checking room, because WakeProducer() only
        // notifies while it is set: announcing the wait after the check would
        // miss a wake-up that lands in between, and the producer would sit out
        // the whole timeout. A stale "waiter" only costs one spurious notify.
        m_producerWaiting.store(true, std::memory_order_seq_cst);
        bool hasRoom = false;
        for (;;) {
            if (!Full()) {
                hasRoom = true;
                break;
            }
            if (m_shutdown.load(std::memory_order_acquire)) {
                break;
            }
            if (m_condNotFull.wait_until(lock, deadline) == std::cv_status::timeout) {
                hasRoom = !Full();
                break;
            }
        }
        m_producerWaiting.store(false, std::memory_order_seq_cst);
        return hasRoom;
    }

    /**
     * @brief Returns a snapshot of the queue counters.
     */
    QueueCounters GetStats() const {
        QueueCounters counters;
        if (m_fallback) {
            const typename ConcurrentQueue<T>::QueueCounters fallbackCounters = m_fallback->GetStats();
            counters.size          = fallbackCounters.size;
            counters.capacity      = fallbackCounters.capacity;
            counters.highWaterMark = fallbackCounters.highWaterMark;
            counters.pushed        = fallbackCounters.pushed;
            counters.popped        = fallbackCounters.popped;
            counters.discardedTotal = fallbackCounters.discardedTotal;
            return counters;
        }
        counters.size          = getSize();
        counters.capacity      = static_cast<std::size_t>(m_capacity);
        counters.highWaterMark = m_highWaterMark.load(std::memory_order_relaxed);
        // The ring keeps no separate per-message counters: every successful
        // push/pop moves the respective index by exactly one, and the hot path
        // must not touch a third cache line for statistics. restart() and clear()
        // fold the indices into a baseline first, so these two still only grow
        // across a Stop()/Start() pair.
        //
        // An eviction (overwrite-oldest mode) advances head without delivering,
        // so the published popped total subtracts those evictions back out. Read
        // the eviction count before head: it never exceeds head, so reading it
        // first keeps head >= evicted within the sample and the subtraction safe.
        const std::uint64_t evicted = m_evictedTotal.load(std::memory_order_relaxed);
        const std::size_t head = m_head.load(std::memory_order_acquire);
        counters.pushed = m_pushedBase + m_tail.load(std::memory_order_relaxed);
        const std::uint64_t deliveredHead = m_poppedBase + head;
        counters.popped = deliveredHead >= evicted ? deliveredHead - evicted : 0;
        counters.discardedTotal = m_discardedTotal.load(std::memory_order_relaxed);
        return counters;
    }

    /**
     * @brief Forgets the deepest backlog seen so far.
     * @details Only the water mark restarts; the pushed/popped counters keep
     * growing so two snapshots can still be subtracted. Producers race with this
     * by design: a push that lands during the reset may record a depth against
     * the previous window, which a caller avoids by resetting a stopped queue.
     */
    void resetHighWaterMark() {
        if (m_fallback) {
            m_fallback->resetHighWaterMark();
            return;
        }
        m_highWaterMark.store(getSize(), std::memory_order_relaxed);
    }

    /**
     * @brief Capacity passed to the constructor (non-positive means unbounded).
     */
    int capacity() const { return m_capacity; }

    /**
     * @brief True when the queue uses the lock-free ring (bounded capacity).
     */
    bool hasLockFreeStorage() const { return m_fallback == nullptr; }

private:
    /// Padding unit for the hot indices: one cache line, doubled to also keep
    /// the adjacent-line prefetcher of recent cores from pulling in the
    /// neighbouring index.
    static constexpr std::size_t kCacheLineSize = 128;

    /// How long a blocking path re-checks the ring before it parks on the
    /// condition variable. Both ends of an edge are usually only a processing
    /// batch apart, while parking costs a round trip through the OS scheduler:
    /// measured on a saturated 3-stage pipeline with a small (single-digit) edge
    /// capacity the wake round trip dominates and caps throughput at ~480k msg/s
    /// with a 2 us budget, at ~1.06M with 8 us, ~1.63M with 20 us and ~1.71M with
    /// 24 us (average latency dropping from ~34 us to ~10 us on the way).
    ///
    /// A single fixed budget cannot serve both ends of that trade-off: a
    /// saturated pipeline wants a long spin to ride out the peer's scheduling
    /// gap instead of paying a park/wake-up round trip, while an idle pipeline
    /// (a 60 fps source, say) wants to park almost immediately so it does not
    /// burn a core. Each side therefore keeps its own budget and adapts it from
    /// its own history (see m_producerSpinBudgetMicros): a spin that succeeds
    /// means the peer is keeping up, so the next wait may spin longer; a spin
    /// that times out means the edge is genuinely idle, so the next wait parks
    /// quickly. The budget is a bound, not a promise, so a genuinely idle stage
    /// still parks and sleeps.
    static constexpr int kSpinBudgetBusyMicros = 200;
    static constexpr int kSpinBudgetIdleMicros = 20;
    /// Per-side adaptive budget: the value the owning thread uses on its next
    /// blocking wait. A spin that succeeds means the peer is keeping up, so the
    /// next wait may spin longer; a spin that times out means the edge is
    /// genuinely idle, so the next wait parks quickly. Each is touched only by
    /// its own thread (the producer for m_producerSpinBudgetMicros, the consumer
    /// for m_consumerSpinBudgetMicros), so no synchronization is needed. Both
    /// start busy: a saturated pipeline is the common case, and an idle one
    /// settles to the idle budget after its first timed-out spin.
    int m_producerSpinBudgetMicros = kSpinBudgetBusyMicros;
    int m_consumerSpinBudgetMicros = kSpinBudgetBusyMicros;
    /// The far index is polled every kSpinProgressMask+1 pauses, so a peer that
    /// is moving renews the budget promptly.
    static constexpr int kSpinProgressMask = 15;
    /// A spinning producer refreshes its cached head every kSpinRefreshMask+1
    /// attempts instead of every attempt: the consumer's head line is the one it
    /// writes, so reading it every pause keeps it shared in the producer's cache
    /// and makes the consumer's next store pay an RFO. A stale cached head only
    /// delays the push by a few pauses.
    static constexpr int kSpinRefreshMask = 3;
    /// The clock and the shutdown flag are checked every kSpinClockMask+1
    /// pauses: a steady_clock read costs about as much as a dozen pauses, and a
    /// shutdown is still noticed within a few microseconds.
    static constexpr int kSpinClockMask = 127;
    /// Upper bound for a parked consumer in waitAndPop(): it re-checks the queue
    /// and the shutdown flag at most this often, so a missed wake-up delays it by
    /// one poll instead of parking it for the rest of the run.
    static constexpr int kParkTimeoutMs = 5;
    /// How many claim attempts PopIfAvailableOverwrite() makes before it reports
    /// "nothing this time". A producer overwriting continuously can keep losing
    /// the race to the consumer; the bound keeps a tryPop() call non-blocking
    /// (the caller retries on its next turn), while a success still takes one
    /// compare-exchange.
    static constexpr int kOverwriteClaimRetries = 64;

    /// One relaxed spin iteration for the calling core.
    static void SpinPause() {
#if defined(_MSC_VER) && (defined(_M_X64) || defined(_M_IX86))
        _mm_pause();
#elif defined(__GNUC__) && (defined(__x86_64__) || defined(__i386__))
        __builtin_ia32_pause();
#else
        std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
    }

    /**
     * @brief Retries @p attempt while the other side keeps making progress.
     *
     * The blocking paths are entered on every full/empty transition of an edge,
     * and both ends of an edge are normally only one processing batch apart.
     * Parking on a condition variable costs a round trip through the OS
     * scheduler (microseconds), while re-checking the ring costs nanoseconds, so
     * a thread spins as long as the other end is actually moving: every change
     * of @p progress (the far index) renews the budget. A stage whose peer is
     * idle never renews it and parks after @p budgetMicros, so an idle pipeline
     * still sleeps instead of burning a core.
     *
     * @p budgetMicros is the caller's own adaptive budget (see
     * kSpinBudgetBusyMicros): it is read on entry and rewritten on exit -- busy
     * after a success, idle after a timeout -- so the next wait on this side
     * starts from what this one learned about the peer.
     *
     * @return 1 on success, 0 when the budget expired, -1 on shutdown.
     */
    template <typename Attempt, typename Progress>
    int SpinAttempt(Attempt attempt, Progress progress, int& budgetMicros) {
        const auto budget    = std::chrono::microseconds(budgetMicros);
        std::size_t observed = progress();
        auto deadline        = std::chrono::steady_clock::now() + budget;
        for (int tick = 0;; ++tick) {
            if (attempt(tick)) {
                budgetMicros = kSpinBudgetBusyMicros;
                return 1;
            }
            if ((tick & kSpinProgressMask) == 0) {
                const std::size_t current = progress();
                if (current != observed) {
                    observed = current;
                    deadline = std::chrono::steady_clock::now() + budget;
                }
            }
            if ((tick & kSpinClockMask) == 0) {
                if (m_shutdown.load(std::memory_order_acquire)) {
                    return -1;
                }
                if (std::chrono::steady_clock::now() >= deadline) {
                    budgetMicros = kSpinBudgetIdleMicros;
                    return 0;
                }
            }
            SpinPause();
        }
    }

    /// Slot claim states used only in overwrite-oldest mode.
    enum ClaimState : std::uint8_t {
        kClaimNone = 0,  ///< nobody is touching the slot
        kClaimRead = 1,  ///< a consumer is copying the item out
        kClaimEvict = 2  ///< a producer is destroying the oldest item
    };

    struct Slot {
        typename std::aligned_storage<sizeof(T), alignof(T)>::type storage;
        /// Write generation of the item in this slot: an item written at ring
        /// position p carries seq = p + 1, and a free slot carries the sentinel
        /// 0 (never equal to a live tag, so a stale head can never make a freed
        /// slot look live). Only touched in overwrite-oldest mode.
        std::atomic<std::uint64_t> seq;
        /// See ClaimState. A plain byte would race; the compare-exchange in
        /// PutEvictOldest()/PopIfAvailableOverwrite() owns the slot.
        std::atomic<std::uint8_t> claim;
    };

    T* ElementAt(std::size_t index) const {
        return reinterpret_cast<T*>(
            const_cast<typename std::aligned_storage<sizeof(T), alignof(T)>::type*>(&m_slots[index].storage));
    }

    /// Ring position -> slot index. A power-of-two capacity masks instead of
    /// taking a runtime modulo (a 30-40 cycle divide on the hot path).
    std::size_t SlotIndex(std::size_t position) const {
        return m_powerOfTwo ? (position & m_slotMask) : (position % m_slotCount);
    }

    /**
     * @brief Destroys the buffered items and counts them as discarded.
     *
     * Caller must hold m_waitMutex. The items are destroyed *before* the indices
     * are rewound: ~SpscQueue() only walks [head, tail), so zeroing them first
     * would make the leftovers unreachable -- every T still parked in a slot
     * would keep its payload alive for good, and the next run would placement-new
     * over a live object. Neither is recoverable afterwards.
     *
     * The indices are then folded into the published baselines so pushed/popped
     * never go backwards, and the count of what was destroyed goes into
     * discardedTotal instead of either of them.
     */
    void DiscardBufferedLocked() {
        const std::size_t head = m_head.load(std::memory_order_relaxed);
        const std::size_t tail = m_tail.load(std::memory_order_relaxed);
        for (std::size_t index = head; index != tail; ++index) {
            ElementAt(SlotIndex(index))->~T();
        }
        // Evicted items (overwrite-oldest mode) were published as discarded and
        // never as pops, so fold them out of the popped baseline before the
        // indices are rewound. head - evicted is the delivered count.
        const std::uint64_t evicted = m_evictedTotal.load(std::memory_order_relaxed);
        const std::size_t delivered = head >= static_cast<std::size_t>(evicted)
                                          ? head - static_cast<std::size_t>(evicted)
                                          : 0;
        m_pushedBase += tail;
        m_poppedBase += delivered;
        m_discardedTotal.fetch_add(static_cast<std::uint64_t>(tail - head), std::memory_order_relaxed);
        m_evictedTotal.store(0, std::memory_order_relaxed);
        m_head.store(0, std::memory_order_release);
        m_tail.store(0, std::memory_order_release);
        // The cached indices are lower bounds on the real ones; after a rewind
        // they would be larger than the new head/tail and underflow the size
        // arithmetic, so they are rewound with them.
        m_cachedHead = 0;
        m_cachedTail = 0;
        // Every slot is free again. Zero is the free sentinel (see the
        // constructor); re-published items are tagged from tail + 1 == 1.
        for (std::size_t index = 0; index < m_slotCount; ++index) {
            m_slots[index].seq.store(0, std::memory_order_relaxed);
            m_slots[index].claim.store(kClaimNone, std::memory_order_relaxed);
        }
    }

    /// Producer-side "is there no room" check, used by waitForRoom().
    bool Full() const {
        if (m_fallback) {
            // The fallback has no lock-free size: a negative capacity means
            // unbounded there, so a full check only means anything when the
            // fallback queue carries a capacity of its own.
            return getSize() >= static_cast<std::size_t>(m_capacity);
        }
        return m_tail.load(std::memory_order_relaxed) - m_head.load(std::memory_order_acquire) >= m_slotCount;
    }

    /**
     * @brief Publishes @p item when a free slot is available.
     *
     * @p item is moved only on success, so a caller that retries keeps a valid
     * object. The caller must be the single producer.
     */
    bool PutIfSpace(T& item, bool refresh = true) {
        const std::size_t tail = m_tail.load(std::memory_order_relaxed);
        // The consumer only ever advances head, so the cached value is a lower
        // bound: reload it only when the ring looks full. Without this the
        // producer pulls the consumer's head line on every push, which is a
        // cross-core transfer per message. A spinning producer passes refresh
        // false on most attempts so the consumer's head line stays in its own
        // cache; a stale cached head only delays the push by a few pauses.
        // Only a spin retry passes refresh=false; the first attempt (the
        // push/tryPush PutIfSpace call) still refreshes, so a stale cached head
        // can never turn "room available" into a false "full".
        if (tail - m_cachedHead >= m_slotCount) {
            if (refresh) {
                m_cachedHead = m_head.load(std::memory_order_acquire);
            }
            if (tail - m_cachedHead >= m_slotCount) {
                return false;
            }
        }
        const std::size_t size = tail - m_cachedHead;
        const std::size_t index = SlotIndex(tail);
        new (ElementAt(index)) T(std::move(item));
        if (m_overwriteOldest) {
            // Tag the slot with the generation this item belongs to so a consumer
            // that claims it can tell a stale head from a live one. Published
            // (release) before the tail store that makes the item visible.
            m_slots[index].seq.store(tail + 1, std::memory_order_release);
            m_slots[index].claim.store(kClaimNone, std::memory_order_relaxed);
        }
        // seq_cst, not release: this store both publishes the item and acts as
        // the StoreLoad barrier before WakeConsumer() reads the wait flag (the
        // index line is already owned by this core, so the locked store is
        // cheap). Measured: release loses wake-ups.
        m_tail.store(tail + 1, m_localMode ? std::memory_order_relaxed : std::memory_order_seq_cst);
        // m_cachedHead is a lower bound on the real head, so size + 1 is a
        // conservative upper bound on the depth reached by this push. Do not
        // re-read m_head after publishing: the consumer may already have popped
        // this item, making tail - head wrap to SIZE_MAX (and +1 wrap to zero).
        // The estimate can overstate the exact peak when the cached head is stale,
        // but it never loses a peak because the consumer wins this race.
        const std::size_t candidateHighWater = size + 1;
        if (candidateHighWater > m_highWaterMark.load(std::memory_order_relaxed)) {
            m_highWaterMark.store(candidateHighWater, std::memory_order_relaxed);
        }
        return true;
    }

    /**
     * @brief Publishes @p item, evicting the oldest one when the ring is full.
     *
     * @details Only the single producer calls this. The oldest item lives in the
     * same physical slot the new one will take (when full, tail % N == head % N),
     * so eviction and publication are one step: claim the slot, destroy the old
     * item, advance head, then write the new item for position @p tail. The slot
     * claim keeps the consumer from copying the item that is being destroyed.
     *
     * @return false once the queue has been shut down.
     */
    bool PutEvictOldest(T& item, bool* evicted = nullptr) {
        if (evicted != nullptr) {
            *evicted = false;
        }
        for (;;) {
            if (m_shutdown.load(std::memory_order_relaxed)) {
                return false;
            }
            const std::size_t tail = m_tail.load(std::memory_order_relaxed);
            const std::size_t head = m_head.load(std::memory_order_acquire);
            if (tail - head < m_slotCount) {
                // There is room after all: publish normally, no eviction needed.
                if (PutIfSpace(item)) {
                    return true;
                }
                continue;
            }
            const std::size_t index = SlotIndex(head);
            Slot& slot = m_slots[index];
            std::uint8_t expected = kClaimNone;
            if (!slot.claim.compare_exchange_strong(expected, kClaimEvict, std::memory_order_acq_rel,
                                                    std::memory_order_acquire)) {
                // The consumer is copying this very slot; let it finish.
                SpinPause();
                continue;
            }
            // The head we read may be stale: if the consumer consumed the item
            // between our head load and the claim, the slot no longer holds
            // position `head`. Check the generation before destroying anything.
            if (slot.seq.load(std::memory_order_acquire) != head + 1) {
                slot.claim.store(kClaimNone, std::memory_order_release);
                continue;
            }
            ElementAt(index)->~T();
            m_discardedTotal.fetch_add(1, std::memory_order_relaxed);
            m_evictedTotal.fetch_add(1, std::memory_order_relaxed);
            if (evicted != nullptr) {
                *evicted = true;
            }
            // Advance the head by one. fetch_add, not store(head + 1): the value
            // validated above is the true head only while the claim is held, and
            // by the time a plain store lands the consumer may already have
            // popped the next item and published head + 1. Storing the stale
            // value would rewind head, break the tail - head <= capacity
            // invariant, and leave both sides failing the generation check
            // forever. The check guarantees this slot held position `head`, so
            // exactly one increment belongs to this eviction.
            m_head.fetch_add(1, m_localMode ? std::memory_order_relaxed : std::memory_order_seq_cst);
            new (ElementAt(index)) T(std::move(item));
            slot.seq.store(tail + 1, std::memory_order_release);
            slot.claim.store(kClaimNone, std::memory_order_release);
            m_tail.store(tail + 1, m_localMode ? std::memory_order_relaxed : std::memory_order_seq_cst);
            const std::size_t depth = tail - head;    // still full: one in, one out
            if (depth > m_highWaterMark.load(std::memory_order_relaxed)) {
                m_highWaterMark.store(depth, std::memory_order_relaxed);
            }
            return true;
        }
    }

    /**
     * @brief Takes the head item when one is published. Caller: single consumer.
     */
    bool PopIfAvailable(T& itemRef) {
        if (m_overwriteOldest) {
            return PopIfAvailableOverwrite(itemRef);
        }
        const std::size_t head = m_head.load(std::memory_order_relaxed);
        // The producer only ever advances tail, so the cached value is a lower
        // bound: reload it only when the ring looks empty. This keeps the
        // consumer from pulling the producer's tail line on every pop.
        if (head == m_cachedTail) {
            m_cachedTail = m_tail.load(std::memory_order_acquire);    // sees the item
            if (head == m_cachedTail) {
                return false;
            }
        }
        T* slot = ElementAt(SlotIndex(head));
        itemRef = std::move(*slot);
        slot->~T();
        // A slot just became free: publish the new head with seq_cst so the
        // producer may reuse it; this is also the StoreLoad barrier before
        // WakeProducer() reads the wait flag (same reason as m_tail).
        m_head.store(head + 1, m_localMode ? std::memory_order_relaxed : std::memory_order_seq_cst);
        return true;
    }

    /**
     * @brief PopIfAvailable() for overwrite-oldest mode.
     *
     * @details The producer may evict the head slot while it is being copied, so
     * the consumer first claims the slot with a compare-exchange. Only one of
     * {consumer, evicting producer} can own it; the loser retries with a fresh
     * head. A bounded retry keeps a tryPop() call from spinning behind a producer
     * that is overwriting continuously.
     */
    bool PopIfAvailableOverwrite(T& itemRef) {
        for (int attempt = 0; attempt < kOverwriteClaimRetries; ++attempt) {
            const std::size_t head = m_head.load(std::memory_order_acquire);
            const std::size_t tail = m_tail.load(std::memory_order_acquire);
            if (head == tail) {
                return false;
            }
            const std::size_t index = SlotIndex(head);
            Slot& slot = m_slots[index];
            std::uint8_t expected = kClaimNone;
            if (!slot.claim.compare_exchange_strong(expected, kClaimRead, std::memory_order_acq_rel,
                                                    std::memory_order_acquire)) {
                // A producer is evicting this slot; retry with a fresh head.
                SpinPause();
                continue;
            }
            if (slot.seq.load(std::memory_order_acquire) != head + 1) {
                // The oldest item was evicted and head moved since we read it.
                slot.claim.store(kClaimNone, std::memory_order_release);
                continue;
            }
            T* slotElement = ElementAt(index);
            itemRef = std::move(*slotElement);
            slotElement->~T();
            // Mark the slot free (sentinel 0, never equal to a live tag) before
            // releasing the claim. Marking it with head + capacity instead made
            // the free tag identical to the live tag of the item just consumed
            // when capacity is 1, so a producer holding a stale head evicted the
            // already-consumed slot a second time.
            slot.seq.store(0, std::memory_order_release);
            slot.claim.store(kClaimNone, std::memory_order_release);
            // Increment, never store head + 1: between releasing the claim and
            // this store the producer can evict the next item and advance head;
            // a stale store would rewind that advance and wedge the queue. The
            // generation check above proved this slot held the true head, so
            // one increment is exactly this pop.
            m_head.fetch_add(1, m_localMode ? std::memory_order_relaxed : std::memory_order_seq_cst);
            return true;
        }
        return false;
    }

    /**
     * @brief Wakes a consumer that is already waiting. Caller must not hold m_waitMutex.
     */
    void WakeConsumer() {
        // Keep seq_cst: together with the waiter's seq_cst store it forms the
        // Dekker handshake ensuring "nobody is waiting" is read before the other
        // side's "I am going to sleep" store; otherwise the wake-up is lost
        // forever. The index store (m_tail in PutIfSpace) is a StoreLoad barrier
        // as well, and measured release loses wake-ups. relaxed + acquire fence
        // saves nothing on x86 while leaving the seq_cst total order, so it is
        // not used.
        if (m_consumerWaiting.load(std::memory_order_seq_cst)) {
            std::lock_guard<std::mutex> lock(m_waitMutex);
            m_condNotEmpty.notify_one();
        }
    }

    /**
     * @brief Wakes a producer that is already waiting. Caller must not hold m_waitMutex.
     */
    void WakeProducer() {
        // Same as WakeConsumer: seq_cst is half of the Dekker handshake and must
        // not be relaxed.
        if (m_producerWaiting.load(std::memory_order_seq_cst)) {
            std::lock_guard<std::mutex> lock(m_waitMutex);
            m_condNotFull.notify_one();
        }
    }

    int m_capacity          = -1;
    std::size_t m_slotCount = 0;
    /// True when m_slotCount is a power of two; see SlotIndex().
    bool m_powerOfTwo       = false;
    /// m_slotCount - 1, used as the mask when m_powerOfTwo is true.
    std::size_t m_slotMask  = 0;
    std::unique_ptr<Slot[]> m_slots;
    std::unique_ptr<ConcurrentQueue<T>> m_fallback;

    // Producer-owned hot line: tail moves on every push, the high-water mark is
    // only ever written by the producer (read by observers via GetStats()).
    struct ProducerHotFields
    {
        std::atomic<std::size_t> tail{0};
        std::size_t cachedHead = 0;
        bool localMode = false;
        bool overwriteOldest = false;
        std::atomic<std::size_t> highWaterMark{0};
    };
    static_assert(sizeof(ProducerHotFields) <= kCacheLineSize,
                  "producer hot fields must fit in one cache line");
    std::atomic<std::size_t> m_tail{0};
    /// Producer-local lower bound on m_head; reloaded only when the ring looks
    /// full. Plain (not atomic): only the single producer touches it.
    std::size_t m_cachedHead = 0;

    /// Set before any worker thread starts; read on both hot paths.
    bool m_localMode = false;
    /// Overwrite-oldest mode; see SetOverwriteOldest(). Set before threads start.
    bool m_overwriteOldest = false;
    std::atomic<std::size_t> m_highWaterMark{0};
    char m_producerLine[kCacheLineSize - sizeof(ProducerHotFields)];

    // Consumer-owned hot line: head moves on every pop, and cachedTail is the
    // consumer-local lower bound on m_tail. Keeping cachedTail here avoids
    // invalidating the producer's m_tail line when a paced/lightly loaded queue
    // drains between messages.
    struct ConsumerHotFields
    {
        std::atomic<std::size_t> head{0};
        std::size_t cachedTail = 0;
    };
    static_assert(sizeof(ConsumerHotFields) <= kCacheLineSize,
                  "consumer hot fields must fit in one cache line");
    std::atomic<std::size_t> m_head{0};
    /// Consumer-local lower bound on m_tail; reloaded only when the ring looks
    /// empty. Plain (not atomic): only the single consumer touches it.
    std::size_t m_cachedTail = 0;
    char m_consumerLine[kCacheLineSize - sizeof(ConsumerHotFields)];

    // Handshake flags: written by the side that is about to sleep, read by the
    // other side's wake path on every message, so each gets its own line as
    // well -- a sleeping thread must not invalidate a hot index line.
    std::atomic<bool> m_consumerWaiting{false};
    char m_consumerWaitingLine[kCacheLineSize - sizeof(std::atomic<bool>)];
    std::atomic<bool> m_producerWaiting{false};
    char m_producerWaitingLine[kCacheLineSize - sizeof(std::atomic<bool>)];

    // Cold state: touched only when a thread actually has to sleep.
    std::atomic<bool> m_shutdown{false};
    mutable std::mutex m_waitMutex;
    std::condition_variable m_condNotEmpty;
    std::condition_variable m_condNotFull;

    // Offsets folded in by restart()/clear(): the hot indices are rewound there,
    // but the published *Total values must not go backwards, so GetStats() adds
    // these. Written only when no thread is using the queue (the caller's
    // contract for both calls); read by GetStats().
    std::size_t m_pushedBase = 0;
    std::size_t m_poppedBase = 0;
    // Items clear()/restart() destroyed, plus overwrite-oldest evictions. Kept
    // apart from the pushed/popped indices so
    // pushed == popped + size + discarded stays exact.
    std::atomic<std::uint64_t> m_discardedTotal{0};
    // Subset of m_discardedTotal produced by overwrite-oldest evictions; the
    // published popped total subtracts it because an eviction moves head without
    // a delivery. Stays 0 on every non-overwrite edge.
    std::atomic<std::uint64_t> m_evictedTotal{0};

    friend struct SpscQueueLayoutProbe;
};

// C++14 needs an out-of-class definition for a static constexpr data member as
// soon as it is odr-used, and std::chrono::milliseconds(kParkTimeoutMs) does that
// at -O0. Release builds constant-fold the value and link, so the omission only
// shows up as a link error in a Debug build. A member of a class template is
// exempt from the one-definition rule, so defining it in the header is safe.
template <typename T>
constexpr int SpscQueue<T>::kParkTimeoutMs;

}    // namespace nexusflow

#endif    // NEXUSFLOW_COMMON_SPSC_QUEUE_HPP
