package edu.hse.concurrency.cache;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private final Object lock = new Object();
    private final CacheConfig config;
    private final CacheLoader<K, V> loader;
    private final LongSupplier nanoTime;
    private final long freshTtlNanos;
    private final long staleTtlNanos;
    private final long loadTimeoutNanos;

    private final Map<K, CacheEntry<V>> entries = new HashMap<>();
    private final Map<K, Attempt<K, V>> attempts = new HashMap<>();

    private final ThreadPoolExecutor executor;
    private final ScheduledThreadPoolExecutor timer;

    private boolean closed;

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        this.config = Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");

        freshTtlNanos = config.freshTtl().toNanos();
        staleTtlNanos = config.staleTtl().toNanos();
        loadTimeoutNanos = config.loadTimeout().toNanos();

        executor = new ThreadPoolExecutor(
                config.workers(),
                config.workers(),
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                namedDaemonFactory("async-cache-worker"),
                new ThreadPoolExecutor.AbortPolicy()
        );

        timer = new ScheduledThreadPoolExecutor(1, namedDaemonFactory("async-cache-timer"));
        timer.setRemoveOnCancelPolicy(true);
        timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        timer.setContinueExistingPeriodicTasksAfterShutdownPolicy(false);
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");

        long now = nanoTime.getAsLong();
        CompletableFuture<V> result = new CompletableFuture<>();
        V immediateValue = null;
        Throwable immediateFailure = null;
        boolean completeWithValue = false;
        List<CompletableFuture<V>> timedOutWaiters = List.of();

        synchronized (lock) {
            if (closed) {
                immediateFailure = new IllegalStateException("Cache is closed");
            } else {
                CacheEntry<V> entry = entries.get(key);
                long age = entry == null ? Long.MAX_VALUE : now - entry.publishedAtNanos;

                if (entry != null && age < freshTtlNanos) {
                    immediateValue = entry.value;
                    completeWithValue = true;
                } else if (entry != null && age < freshTtlNanos + staleTtlNanos) {
                    immediateValue = entry.value;
                    completeWithValue = true;

                    Attempt<K, V> attempt = attempts.get(key);
                    if (attempt != null && !attempt.timedOut
                            && isDeadlineReached(attempt)) {
                        timedOutWaiters = expireAttemptLocked(attempt);
                        attempt = attempts.get(key);
                    }
                    if (attempt == null) {
                        startAttemptLocked(key, null);
                    }
                } else {
                    Attempt<K, V> attempt = attempts.get(key);
                    if (attempt != null && !attempt.timedOut
                            && isDeadlineReached(attempt)) {
                        timedOutWaiters = expireAttemptLocked(attempt);
                        attempt = attempts.get(key);
                    }

                    if (attempt != null) {
                        if (attempt.timedOut) {
                            immediateFailure = new TimeoutException("Loading this key has timed out");
                        } else {
                            attempt.waiters.add(result);
                        }
                    } else {
                        RejectedExecutionException rejection = startAttemptLocked(key, result);
                        if (rejection != null) {
                            immediateFailure = rejection;
                        }
                    }
                }
            }
        }

        TimeoutException timeout = new TimeoutException("Cache load timed out");
        for (CompletableFuture<V> waiter : timedOutWaiters) {
            waiter.completeExceptionally(timeout);
        }

        if (completeWithValue) {
            result.complete(immediateValue);
        } else if (immediateFailure != null) {
            result.completeExceptionally(immediateFailure);
        }
        return result;
    }

    private boolean isDeadlineReached(Attempt<K, V> attempt) {
        return System.nanoTime() - attempt.submittedAtNanos >= loadTimeoutNanos;
    }

    /**
     * Must be called while holding {@link #lock}. A timed-out attempt that has
     * not entered the loader no longer owns its key; an invoked loader keeps it
     * until its stage (or loader call) completes.
     */
    private List<CompletableFuture<V>> expireAttemptLocked(Attempt<K, V> attempt) {
        attempt.timedOut = true;
        List<CompletableFuture<V>> waiters = new ArrayList<>(attempt.waiters);
        attempt.waiters.clear();

        if (!attempt.loaderInvoked) {
            attempt.done = true;
            attempts.remove(attempt.key, attempt);
            if (attempt.timeoutTask != null) {
                attempt.timeoutTask.cancel(false);
            }
            attempt.task.cancel(false);
            executor.remove(attempt.task);
        }
        return waiters;
    }

    /**
     * Must be called while holding {@link #lock}. A stale refresh has no waiter;
     * a cache miss always supplies the future of the calling get().
     */
    private RejectedExecutionException startAttemptLocked(K key, CompletableFuture<V> waiter) {
        Attempt<K, V> attempt = new Attempt<>(key);
        if (waiter != null) {
            attempt.waiters.add(waiter);
        }
        attempt.task = new FutureTask<>(() -> {
            runAttempt(attempt);
            return null;
        });

        attempts.put(key, attempt);
        attempt.submittedAtNanos = System.nanoTime();

        try {
            executor.execute(attempt.task);
        } catch (RejectedExecutionException rejected) {
            attempts.remove(key, attempt);
            attempt.done = true;
            attempt.task.cancel(false);
            return rejected;
        }

        try {
            long elapsed = System.nanoTime() - attempt.submittedAtNanos;
            long remaining = Math.max(0L, loadTimeoutNanos - elapsed);
            attempt.timeoutTask = timer.schedule(
                    () -> onTimeout(attempt),
                    remaining,
                    TimeUnit.NANOSECONDS
            );
            return null;
        } catch (RuntimeException schedulingFailure) {
            attempts.remove(key, attempt);
            attempt.done = true;
            attempt.task.cancel(false);
            executor.remove(attempt.task);
            return new RejectedExecutionException(
                    "Unable to schedule the cache load timeout", schedulingFailure);
        }
    }

    private void runAttempt(Attempt<K, V> attempt) {
        List<CompletableFuture<V>> timedOutWaiters = List.of();
        boolean shouldInvokeLoader;

        synchronized (lock) {
            if (closed || attempt.done) {
                return;
            }
            if (isDeadlineReached(attempt)) {
                timedOutWaiters = expireAttemptLocked(attempt);
                shouldInvokeLoader = false;
            } else {
                attempt.loaderInvoked = true;
                shouldInvokeLoader = true;
            }
        }

        if (!timedOutWaiters.isEmpty()) {
            TimeoutException timeout = new TimeoutException("Cache load timed out");
            for (CompletableFuture<V> waiter : timedOutWaiters) {
                waiter.completeExceptionally(timeout);
            }
        }
        if (!shouldInvokeLoader) {
            return;
        }

        CompletionStage<V> stage;
        try {
            stage = loader.load(attempt.key, this);
        } catch (Throwable failure) {
            finishAttempt(attempt, null, failure);
            return;
        }

        if (stage == null) {
            finishAttempt(attempt, null, new NullPointerException("CacheLoader returned a null stage"));
            return;
        }

        try {
            stage.whenComplete((value, failure) -> finishAttempt(attempt, value, failure));
        } catch (Throwable failure) {
            finishAttempt(attempt, null, failure);
        }
    }

    private void onTimeout(Attempt<K, V> attempt) {
        List<CompletableFuture<V>> waiters;
        synchronized (lock) {
            if (attempt.done || attempt.timedOut) {
                return;
            }
            waiters = expireAttemptLocked(attempt);
        }

        TimeoutException timeout = new TimeoutException("Cache load timed out");
        for (CompletableFuture<V> waiter : waiters) {
            waiter.completeExceptionally(timeout);
        }
    }

    private void finishAttempt(Attempt<K, V> attempt, V value, Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause == null && value == null) {
            cause = new NullPointerException("CacheLoader completed with a null value");
        }

        long publishedAt = cause == null ? nanoTime.getAsLong() : 0L;
        List<CompletableFuture<V>> waiters;
        boolean timedOut;

        synchronized (lock) {
            if (attempt.done) {
                return;
            }

            if (!attempt.timedOut && isDeadlineReached(attempt)) {
                attempt.timedOut = true;
            }

            timedOut = attempt.timedOut;
            attempt.done = true;
            attempts.remove(attempt.key, attempt);
            if (attempt.timeoutTask != null) {
                attempt.timeoutTask.cancel(false);
            }

            if (!closed && !timedOut && cause == null) {
                entries.put(attempt.key, new CacheEntry<>(value, publishedAt));
            }

            waiters = new ArrayList<>(attempt.waiters);
            attempt.waiters.clear();
        }

        if (timedOut) {
            TimeoutException timeout = new TimeoutException("Cache load timed out");
            for (CompletableFuture<V> waiter : waiters) {
                waiter.completeExceptionally(timeout);
            }
        } else if (cause != null) {
            for (CompletableFuture<V> waiter : waiters) {
                waiter.completeExceptionally(cause);
            }
        } else {
            for (CompletableFuture<V> waiter : waiters) {
                waiter.complete(value);
            }
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    @Override
    public void close() {
        List<CompletableFuture<V>> waiters = new ArrayList<>();
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;

            for (Attempt<K, V> attempt : attempts.values()) {
                attempt.done = true;
                if (attempt.timeoutTask != null) {
                    attempt.timeoutTask.cancel(false);
                }
                attempt.task.cancel(true);
                waiters.addAll(attempt.waiters);
                attempt.waiters.clear();
            }
            attempts.clear();
        }

        executor.shutdownNow();
        timer.shutdownNow();

        IllegalStateException failure = new IllegalStateException("Cache is closed");
        for (CompletableFuture<V> waiter : waiters) {
            waiter.completeExceptionally(failure);
        }
    }

    private static ThreadFactory namedDaemonFactory(String prefix) {
        return new ThreadFactory() {
            private int number;

            @Override
            public synchronized Thread newThread(Runnable task) {
                Thread thread = new Thread(task, prefix + "-" + (++number));
                thread.setDaemon(true);
                return thread;
            }
        };
    }

    private static final class CacheEntry<V> {
        private final V value;
        private final long publishedAtNanos;

        private CacheEntry(V value, long publishedAtNanos) {
            this.value = value;
            this.publishedAtNanos = publishedAtNanos;
        }
    }

    private static final class Attempt<K, V> {
        private final K key;
        private final List<CompletableFuture<V>> waiters = new ArrayList<>();

        private FutureTask<Void> task;
        private java.util.concurrent.ScheduledFuture<?> timeoutTask;
        private long submittedAtNanos;
        private boolean loaderInvoked;
        private boolean timedOut;
        private boolean done;

        private Attempt(K key) {
            this.key = key;
        }
    }
}
