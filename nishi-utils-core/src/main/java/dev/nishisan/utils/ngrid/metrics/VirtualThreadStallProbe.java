/*
 *  Copyright (C) 2020-2026 Lucas Nishimura <lucas.nishimura at gmail.com>
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <https://www.gnu.org/licenses/>
 */

package dev.nishisan.utils.ngrid.metrics;

import java.io.Closeable;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Periodic latency probe of the virtual-thread scheduler. On every tick a platform thread starts one
 * tiny virtual thread that records when it actually ran; when the start latency reaches the threshold
 * the probe logs {@value #MARKER} (rate-limited) with the measured delay.
 *
 * <p>Why: NGrid dispatches every inbound message on a virtual thread. On JDK 21 a virtual thread
 * blocked entering a monitor, or parked while holding one, pins its carrier; with as many pinned as the
 * scheduler parallelism, no other virtual thread of the JVM runs — heartbeats included — and nothing
 * else says so ({@code -Djdk.tracePinnedThreads} does not report monitor-entry waits). The probe makes
 * such a stall visible while it happens: if the previous probe has still not run on a later tick, the
 * tick (on the platform thread) reports the ongoing delay instead of starting another one.
 *
 * <p>Cost: one virtual thread per interval, and at most one in flight.
 */
public final class VirtualThreadStallProbe implements Closeable {

    /** Log marker of a scheduler stall. */
    public static final String MARKER = "NGRID_VT_STALL";

    /** Minimum interval between two {@value #MARKER} lines used by {@code NGridNode}. */
    public static final Duration DEFAULT_LOG_INTERVAL = Duration.ofSeconds(10);

    private static final Logger LOGGER = Logger.getLogger(VirtualThreadStallProbe.class.getName());
    private static final long NOT_PENDING = -1L;

    private final String nodeLabel;
    private final ScheduledExecutorService scheduler;
    private final Duration interval;
    private final long thresholdNanos;
    private final long logIntervalNanos;
    /** {@link System#nanoTime()} when the in-flight probe was started, or {@link #NOT_PENDING}. */
    private final AtomicLong pendingSince = new AtomicLong(NOT_PENDING);
    private final AtomicLong stalls = new AtomicLong();
    private final AtomicLong maxDelayNanos = new AtomicLong();
    private final AtomicLong lastLogNanos;
    private final AtomicLong suppressed = new AtomicLong();
    private final AtomicReference<ScheduledFuture<?>> task = new AtomicReference<>();

    /**
     * Creates the probe; {@link #start()} schedules it.
     *
     * @param nodeLabel   node identification for the log line
     * @param scheduler   platform-thread scheduler driving the ticks (must not run on virtual threads)
     * @param interval    tick interval ({@link Duration#ZERO} disables the probe)
     * @param threshold   start latency from which a stall is reported (must be positive)
     * @param logInterval minimum interval between two log lines (the rest is counted as suppressed)
     */
    public VirtualThreadStallProbe(String nodeLabel, ScheduledExecutorService scheduler, Duration interval,
            Duration threshold, Duration logInterval) {
        this.nodeLabel = Objects.requireNonNull(nodeLabel, "nodeLabel");
        this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
        this.interval = Objects.requireNonNull(interval, "interval");
        Objects.requireNonNull(threshold, "threshold");
        Objects.requireNonNull(logInterval, "logInterval");
        if (interval.isNegative()) {
            throw new IllegalArgumentException("interval must not be negative");
        }
        if (threshold.isNegative() || threshold.isZero()) {
            throw new IllegalArgumentException("threshold must be positive");
        }
        this.thresholdNanos = threshold.toNanos();
        this.logIntervalNanos = Math.max(0L, logInterval.toNanos());
        // The first report always logs.
        this.lastLogNanos = new AtomicLong(System.nanoTime() - logIntervalNanos);
    }

    /** Schedules the periodic tick (no-op when the interval is zero or already started). */
    public void start() {
        if (interval.isZero() || task.get() != null) {
            return;
        }
        long periodMs = Math.max(1L, interval.toMillis());
        ScheduledFuture<?> scheduled = scheduler.scheduleAtFixedRate(this::tick, periodMs, periodMs,
                TimeUnit.MILLISECONDS);
        if (!task.compareAndSet(null, scheduled)) {
            scheduled.cancel(false); // a concurrent start() won
        }
    }

    /** Stops the periodic tick. */
    @Override
    public void close() {
        ScheduledFuture<?> current = task.getAndSet(null);
        if (current != null) {
            current.cancel(false);
        }
    }

    /**
     * Number of stalls reported so far (probes that ran at or above the threshold).
     *
     * @return the stall count
     */
    public long stallCount() {
        return stalls.get();
    }

    /**
     * Highest start latency observed so far.
     *
     * @return the highest observed delay, in milliseconds
     */
    public long maxDelayMillis() {
        return TimeUnit.NANOSECONDS.toMillis(maxDelayNanos.get());
    }

    /** One tick, on the platform scheduler thread. */
    void tick() {
        try {
            long now = System.nanoTime();
            long since = pendingSince.get();
            if (since != NOT_PENDING) {
                // The previous probe has not run yet: the scheduler is stalled right now. Report from
                // here — the virtual thread that would report it cannot run.
                long delay = now - since;
                if (delay >= thresholdNanos) {
                    report(delay, true);
                }
                return;
            }
            pendingSince.set(now);
            Thread.ofVirtual().name("ngrid-vt-stall-probe").start(() -> probeRan(now));
        } catch (RuntimeException e) {
            pendingSince.set(NOT_PENDING);
            LOGGER.log(Level.FINE, "Virtual-thread stall probe tick failed", e);
        }
    }

    private void probeRan(long startedAt) {
        long delay = System.nanoTime() - startedAt;
        pendingSince.set(NOT_PENDING);
        maxDelayNanos.accumulateAndGet(delay, Math::max);
        if (delay >= thresholdNanos) {
            stalls.incrementAndGet();
            report(delay, false);
        }
    }

    private void report(long delayNanos, boolean ongoing) {
        long now = System.nanoTime();
        long last = lastLogNanos.get();
        if (now - last < logIntervalNanos || !lastLogNanos.compareAndSet(last, now)) {
            suppressed.incrementAndGet();
            return;
        }
        long skipped = suppressed.getAndSet(0L);
        LOGGER.warning(() -> MARKER + " node=" + nodeLabel
                + " delayMs=" + TimeUnit.NANOSECONDS.toMillis(delayNanos)
                + " thresholdMs=" + TimeUnit.NANOSECONDS.toMillis(thresholdNanos)
                + " ongoing=" + ongoing
                + " suppressed=" + skipped);
    }
}
