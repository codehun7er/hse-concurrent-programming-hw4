package edu.hse.concurrency.cache;

import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private static final String CLOSED_MESSAGE = "Cache is closed";

    private final CacheLoader<K, V> loader;
    private final LongSupplier nanoTime;
    private final long freshNanos;
    private final long expiryNanos;
    private final long timeoutNanos;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor timer;
    private final ConcurrentHashMap<K, Entry<V>> entries = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<K, Attempt> attempts = new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.freshNanos = config.freshTtl().toNanos();
        this.expiryNanos = freshNanos + config.staleTtl().toNanos();
        this.timeoutNanos = config.loadTimeout().toNanos();
        this.workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                Thread.ofPlatform().name("cache-loader-", 0).daemon().factory(),
                new ThreadPoolExecutor.AbortPolicy());
        this.timer = new ScheduledThreadPoolExecutor(1, Thread.ofPlatform().name("cache-timeout").daemon().factory());
        timer.setRemoveOnCancelPolicy(true);
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");
        if (closed.get()) {
            return CompletableFuture.failedFuture(new IllegalStateException(CLOSED_MESSAGE));
        }
        long now = nanoTime.getAsLong();
        Entry<V> entry = entries.get(key);
        if (isFresh(entry, now)) {
            return CompletableFuture.completedFuture(entry.value());
        }
        Attempt attempt = attemptFor(key, now);
        if (entry != null && !isExpired(entry, now)) {
            return CompletableFuture.completedFuture(entry.value());
        }
        if (attempt == null) {
            return CompletableFuture.completedFuture(entries.get(key).value());
        }
        if (attempt.isOverdue()) {
            expire(attempt);
        }
        return attempt.subscribe();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        workers.shutdownNow();
        timer.shutdownNow();
        attempts.values().forEach(attempt -> attempt.fail(new IllegalStateException(CLOSED_MESSAGE)));
        attempts.clear();
    }

    private Attempt attemptFor(K key, long now) {
        Attempt candidate = new Attempt(key);
        Attempt current = attempts.computeIfAbsent(key, k -> isFresh(entries.get(k), now) ? null : candidate);
        if (current == candidate) {
            start(candidate);
        }
        return current;
    }

    private void start(Attempt attempt) {
        attempt.admit();
        try {
            workers.execute(attempt);
            attempt.timeout = timer.schedule(() -> expire(attempt), attempt.remainingNanos(), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException e) {
            finish(attempt, null, e);
            return;
        }
        if (attempt.isSettled()) {
            attempt.timeout.cancel(false);
        }
    }

    private void load(Attempt attempt) {
        if (attempt.isSettled() || attempt.isOverdue()) {
            release(attempt);
            attempt.fail(new TimeoutException("Load timed out"));
            return;
        }
        CompletionStage<V> stage;
        try {
            stage = Objects.requireNonNull(loader.load(attempt.key, this), "Loader returned null stage");
        } catch (Throwable e) {
            finish(attempt, null, e);
            return;
        }
        stage.whenComplete((value, error) -> finish(attempt, value, error));
    }

    private void expire(Attempt attempt) {
        if (workers.remove(attempt)) {
            release(attempt);
        }
        attempt.fail(new TimeoutException("Load timed out"));
    }

    private void finish(Attempt attempt, V value, Throwable error) {
        long publishedAt = nanoTime.getAsLong();
        Throwable failure = failureOf(attempt, value, error);
        if (failure != null) {
            release(attempt);
            attempt.fail(failure);
            return;
        }
        if (attempt.result.complete(value)) {
            entries.put(attempt.key, new Entry<>(value, publishedAt));
        }
        release(attempt);
    }

    private Throwable failureOf(Attempt attempt, V value, Throwable error) {
        if (closed.get()) {
            return new IllegalStateException(CLOSED_MESSAGE);
        }
        if (error != null) {
            return unwrap(error);
        }
        if (attempt.isOverdue()) {
            return new TimeoutException("Load timed out");
        }
        if (value == null) {
            return new NullPointerException("Loader returned null value");
        }
        return null;
    }

    private void release(Attempt attempt) {
        ScheduledFuture<?> timeout = attempt.timeout;
        if (timeout != null) {
            timeout.cancel(false);
        }
        attempts.remove(attempt.key, attempt);
    }

    private boolean isFresh(Entry<V> entry, long now) {
        return entry != null && now - entry.publishedAt() < freshNanos;
    }

    private boolean isExpired(Entry<V> entry, long now) {
        return now - entry.publishedAt() >= expiryNanos;
    }

    private static Throwable unwrap(Throwable error) {
        Throwable cause = error;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    private record Entry<V>(V value, long publishedAt) {
    }

    private final class Attempt implements Runnable {

        final K key;
        final CompletableFuture<V> result = new CompletableFuture<>();
        long deadline;
        volatile boolean admitted;
        volatile ScheduledFuture<?> timeout;

        Attempt(K key) {
            this.key = key;
        }

        @Override
        public void run() {
            load(this);
        }

        void admit() {
            deadline = System.nanoTime() + timeoutNanos;
            admitted = true;
        }

        long remainingNanos() {
            return deadline - System.nanoTime();
        }

        boolean isOverdue() {
            return admitted && System.nanoTime() - deadline >= 0;
        }

        boolean isSettled() {
            return result.isDone();
        }

        void fail(Throwable error) {
            result.completeExceptionally(error);
        }

        CompletableFuture<V> subscribe() {
            CompletableFuture<V> caller = new CompletableFuture<>();
            result.whenComplete((value, error) -> {
                if (error != null) {
                    caller.completeExceptionally(error);
                } else {
                    caller.complete(value);
                }
            });
            return caller;
        }
    }
}
