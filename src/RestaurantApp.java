import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class RestaurantApp {

    public static void main(String[] args) throws Exception {
        Konfig k = Konfig.poUmolchaniyu();

        BlockingQueue<Zakaz> ocheredVhoda = new ArrayBlockingQueue<>(k.emkostVhoda, k.fairQueues);
        BlockingQueue<Talon> ocheredKuhni = new ArrayBlockingQueue<>(k.emkostKuhni, k.fairQueues);

        Sequencer poryadokOtpravki = new Sequencer(1);
        Sequencer poryadokVydachi = new Sequencer(1);

        StopToken stop = new StopToken();

        Metrix m = new Metrix(k);

        ThreadPoolExecutor pulPovarov = new ThreadPoolExecutor(
                k.kolPovarov,
                k.kolPovarov,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(k.emkostOcherediPula, k.fairQueues),
                new NamedThreadFactory("Cook"),
                new BlockingRejectedExecutionHandler(k.putTimeoutMs)
        );

        Kuhnya kuhnya = new Kuhnya(ocheredKuhni, pulPovarov, poryadokVydachi, k, stop, m);
        Thread[] dispetchery = new Thread[k.kolDispetcherovKuhni];
        for (int i = 0; i < dispetchery.length; i++) {
            dispetchery[i] = new Thread(kuhnya::runDispatcher, "Kitchen-Dispatcher-" + (i + 1));
            dispetchery[i].start();
        }

        Thread[] oficianty = new Thread[k.kolOficiantov];
        for (int i = 0; i < k.kolOficiantov; i++) {
            Oficiant o = new Oficiant(i + 1, ocheredVhoda, ocheredKuhni, poryadokOtpravki, k, stop, m);
            oficianty[i] = new Thread(o, "Waiter-" + (i + 1));
            oficianty[i].start();
        }

        ScheduledExecutorService generatorKlientov = Executors.newScheduledThreadPool(
                k.kolPotokovKlientov,
                new NamedThreadFactory("Customers")
        );

        AtomicLong seqZakazov = new AtomicLong(1);
        AtomicLong razmeshcheno = new AtomicLong(0);

        CustomerFeeder[] feeder = new CustomerFeeder[k.kolPotokovKlientov];
        for (int i = 0; i < feeder.length; i++) {
            feeder[i] = new CustomerFeeder(i + 1, generatorKlientov, ocheredVhoda, seqZakazov, razmeshcheno, k, stop, m);
            feeder[i].start();
        }

        long startMs = System.currentTimeMillis();
        long endMs = startMs + k.simulationMillis;

        while (System.currentTimeMillis() < endMs && !stop.stopping.get()) {
            if (k.maxOrders > 0 && razmeshcheno.get() >= k.maxOrders) {
                break;
            }
            Thread.sleep(50);
        }

        stop.stopping.set(true);

        generatorKlientov.shutdownNow();
        generatorKlientov.awaitTermination(2, TimeUnit.SECONDS);

        long itogoZakazov = (k.maxOrders > 0) ? Math.min(razmeshcheno.get(), k.maxOrders) : razmeshcheno.get();

        if (k.gracefulShutdown) {
            Log.nastroiki(k);
            Log.logAlways("Stopping: sending poison orders to waiters...");
            for (int i = 0; i < k.kolOficiantov; i++) {
                ocheredVhoda.offer(Zakaz.poison());
            }

            for (Thread t : oficianty) {
                t.join();
            }

            Log.logAlways("All waiters stopped. Stopping kitchen dispatchers...");
            for (int i = 0; i < dispetchery.length; i++) {
                ocheredKuhni.offer(Talon.poison());
            }
            for (Thread t : dispetchery) {
                t.join();
            }
        } else {
            Log.nastroiki(k);
            Log.logAlways("Stopping (non-graceful): interrupting threads and cancelling pending tickets...");
            for (Thread t : oficianty) t.interrupt();
            for (int i = 0; i < dispetchery.length; i++) dispetchery[i].interrupt();
            kuhnya.otmenitVseOzhidaniya();
            pulPovarov.shutdownNow();
            for (Thread t : oficianty) t.join();
            for (Thread t : dispetchery) t.join();
        }

        if (k.collectStats) {
            m.itog(itogoZakazov, pulPovarov);
        }

        Log.logAlways("Simulation finished.");
    }

    static final class Konfig {
        int kolOficiantov;
        int kolPovarov;

        int emkostVhoda;
        int emkostKuhni;
        int emkostOcherediPula;

        int kolPotokovKlientov;
        int tablesCount;

        int customerPeriodMs;
        int customerJitterMs;

        int deliveryMinMs;
        int deliveryMaxMs;

        int waiterAcceptMinMs;
        int waiterAcceptMaxMs;

        int kolDispetcherovKuhni;

        boolean fairQueues;

        long putTimeoutMs;

        double cookTimeMultiplier;

        boolean strictFifoSubmit;
        boolean strictFifoDeliver;

        long simulationMillis;
        long maxOrders;

        long shutdownAwaitSeconds;

        boolean gracefulShutdown;

        boolean verboseLog;
        int logEveryNOrders;

        boolean collectStats;

        EnumMap<DishType, IntRange> dishTimes;

        static Konfig poUmolchaniyu() {
            Konfig k = new Konfig();

            k.kolOficiantov = 3;
            k.kolPovarov = 3;

            k.emkostVhoda = 30;
            k.emkostKuhni = 15;
            k.emkostOcherediPula = 6;

            k.kolPotokovKlientov = 1;
            k.tablesCount = 12;

            k.customerPeriodMs = 300;
            k.customerJitterMs = 150;

            k.deliveryMinMs = 250;
            k.deliveryMaxMs = 650;

            k.waiterAcceptMinMs = 40;
            k.waiterAcceptMaxMs = 140;

            k.kolDispetcherovKuhni = 1;

            k.fairQueues = true;

            k.putTimeoutMs = 0;

            k.cookTimeMultiplier = 1.0;

            k.strictFifoSubmit = true;
            k.strictFifoDeliver = true;

            k.simulationMillis = 20_000;
            k.maxOrders = 0;

            k.shutdownAwaitSeconds = 10;

            k.gracefulShutdown = true;

            k.verboseLog = true;
            k.logEveryNOrders = 1;

            k.collectStats = true;

            k.dishTimes = new EnumMap<>(DishType.class);
            k.dishTimes.put(DishType.SALAD, new IntRange(700, 1200));
            k.dishTimes.put(DishType.SOUP, new IntRange(900, 1500));
            k.dishTimes.put(DishType.PASTA, new IntRange(1300, 2200));
            k.dishTimes.put(DishType.STEAK, new IntRange(2000, 3600));
            k.dishTimes.put(DishType.DESSERT, new IntRange(800, 1600));

            return k;
        }

        int delaySPravkami(int base, int jitter) {
            if (jitter <= 0) return base;
            int d = ThreadLocalRandom.current().nextInt(-jitter, jitter + 1);
            int v = base + d;
            return Math.max(0, v);
        }
    }

    static final class IntRange {
        final int min;
        final int max;

        IntRange(int min, int max) {
            this.min = min;
            this.max = max;
        }

        int randomMs(double mult) {
            int base = ThreadLocalRandom.current().nextInt(min, max + 1);
            long scaled = Math.round(base * mult);
            if (scaled < 0) scaled = 0;
            if (scaled > Integer.MAX_VALUE) scaled = Integer.MAX_VALUE;
            return (int) scaled;
        }
    }

    enum DishType {
        SALAD, SOUP, PASTA, STEAK, DESSERT;

        static DishType random() {
            DishType[] v = values();
            return v[ThreadLocalRandom.current().nextInt(v.length)];
        }

        int cookMs(Konfig k) {
            IntRange r = k.dishTimes.get(this);
            if (r == null) r = new IntRange(800, 1500);
            return r.randomMs(k.cookTimeMultiplier);
        }
    }

    static final class Zakaz {
        final long id;
        final int stol;
        final DishType blyudo;
        final boolean poison;
        final long sozdanoNanos;

        private Zakaz(long id, int stol, DishType blyudo, boolean poison) {
            this.id = id;
            this.stol = stol;
            this.blyudo = blyudo;
            this.poison = poison;
            this.sozdanoNanos = System.nanoTime();
        }

        static Zakaz normal(long id, int stol, DishType blyudo) {
            return new Zakaz(id, stol, blyudo, false);
        }

        static Zakaz poison() {
            return new Zakaz(-1, -1, null, true);
        }
    }

    static final class GotovoeBlyudo {
        final Zakaz zakaz;
        final long gotovoNanos;

        GotovoeBlyudo(Zakaz zakaz) {
            this.zakaz = zakaz;
            this.gotovoNanos = System.nanoTime();
        }
    }

    static final class Talon {
        final Zakaz zakaz;
        final CompletableFuture<GotovoeBlyudo> signalGotovnosti;
        final boolean poison;
        final long prinyatNanos;
        volatile long otpravlenoNaKuhnyuNanos;
        volatile long nachaloGotovkiNanos;
        volatile long konecGotovkiNanos;

        private Talon(Zakaz zakaz, CompletableFuture<GotovoeBlyudo> signalGotovnosti, boolean poison) {
            this.zakaz = zakaz;
            this.signalGotovnosti = signalGotovnosti;
            this.poison = poison;
            this.prinyatNanos = System.nanoTime();
        }

        static Talon normal(Zakaz z) {
            return new Talon(z, new CompletableFuture<>(), false);
        }

        static Talon poison() {
            return new Talon(Zakaz.poison(), new CompletableFuture<>(), true);
        }
    }

    static final class StopToken {
        final AtomicBoolean stopping = new AtomicBoolean(false);
    }

    static final class CustomerFeeder {
        final int nomer;
        final ScheduledExecutorService scheduler;
        final BlockingQueue<Zakaz> ocheredVhoda;
        final AtomicLong seqZakazov;
        final AtomicLong razmeshcheno;
        final Konfig k;
        final StopToken stop;
        final Metrix m;
        final AtomicBoolean started = new AtomicBoolean(false);

        CustomerFeeder(int nomer,
                       ScheduledExecutorService scheduler,
                       BlockingQueue<Zakaz> ocheredVhoda,
                       AtomicLong seqZakazov,
                       AtomicLong razmeshcheno,
                       Konfig k,
                       StopToken stop,
                       Metrix m) {
            this.nomer = nomer;
            this.scheduler = scheduler;
            this.ocheredVhoda = ocheredVhoda;
            this.seqZakazov = seqZakazov;
            this.razmeshcheno = razmeshcheno;
            this.k = k;
            this.stop = stop;
            this.m = m;
        }

        void start() {
            if (started.compareAndSet(false, true)) {
                scheduleNext(0);
            }
        }

        void scheduleNext(long delayMs) {
            if (stop.stopping.get()) return;
            scheduler.schedule(this::tick, delayMs, TimeUnit.MILLISECONDS);
        }

        void tick() {
            if (stop.stopping.get()) return;

            if (k.maxOrders > 0 && razmeshcheno.get() >= k.maxOrders) {
                return;
            }

            long id = seqZakazov.getAndIncrement();
            int stol = ThreadLocalRandom.current().nextInt(1, k.tablesCount + 1);
            DishType blyudo = DishType.random();
            Zakaz z = Zakaz.normal(id, stol, blyudo);

            boolean ok = QueueUtil.putWithPolicy(ocheredVhoda, z, k.putTimeoutMs);
            if (ok) {
                long placed = razmeshcheno.incrementAndGet();
                m.observeIncomingSize(ocheredVhoda.size());
                Log.logZakaz(k, id, "Client placed order #%d (table %d, %s). IncomingQueue=%d",
                        z.id, z.stol, z.blyudo, ocheredVhoda.size());

                if (k.maxOrders > 0 && placed >= k.maxOrders) {
                    return;
                }
            }

            int nextDelay = k.delaySPravkami(k.customerPeriodMs, k.customerJitterMs);
            scheduleNext(nextDelay);
        }
    }

    static final class Oficiant implements Runnable {
        final int idOficianta;
        final BlockingQueue<Zakaz> ocheredVhoda;
        final BlockingQueue<Talon> ocheredKuhni;
        final Sequencer poryadokOtpravki;
        final Konfig k;
        final StopToken stop;
        final Metrix m;

        Oficiant(int idOficianta,
                 BlockingQueue<Zakaz> ocheredVhoda,
                 BlockingQueue<Talon> ocheredKuhni,
                 Sequencer poryadokOtpravki,
                 Konfig k,
                 StopToken stop,
                 Metrix m) {
            this.idOficianta = idOficianta;
            this.ocheredVhoda = ocheredVhoda;
            this.ocheredKuhni = ocheredKuhni;
            this.poryadokOtpravki = poryadokOtpravki;
            this.k = k;
            this.stop = stop;
            this.m = m;
        }

        @Override
        public void run() {
            Log.nastroiki(k);
            try {
                while (!stop.stopping.get()) {
                    Zakaz z = ocheredVhoda.take();
                    if (z.poison) {
                        Log.logAlways("Waiter-%d received stop signal.", idOficianta);
                        return;
                    }

                    m.observeIncomingSize(ocheredVhoda.size());

                    int prinyatDelay = ThreadLocalRandom.current().nextInt(k.waiterAcceptMinMs, k.waiterAcceptMaxMs + 1);
                    if (prinyatDelay > 0) Thread.sleep(prinyatDelay);

                    Log.logZakaz(k, z.id, "Waiter-%d accepted order #%d (table %d, %s).",
                            idOficianta, z.id, z.stol, z.blyudo);

                    Talon t = Talon.normal(z);
                    m.registerTicket(t);

                    Runnable send = () -> {
                        if (stop.stopping.get()) {
                            t.signalGotovnosti.completeExceptionally(new CancellationException("stopping"));
                            return;
                        }
                        try {
                            boolean ok = QueueUtil.putWithPolicy(ocheredKuhni, t, k.putTimeoutMs);
                            if (!ok) {
                                t.signalGotovnosti.completeExceptionally(new TimeoutException("kitchen queue timeout"));
                                return;
                            }
                            t.otpravlenoNaKuhnyuNanos = System.nanoTime();
                            m.observeKitchenSize(ocheredKuhni.size());
                            Log.logZakaz(k, z.id, "Waiter-%d sent order #%d to kitchen. KitchenQueue=%d",
                                    idOficianta, z.id, ocheredKuhni.size());
                        } catch (Exception e) {
                            t.signalGotovnosti.completeExceptionally(e);
                        }
                    };

                    if (k.strictFifoSubmit) {
                        poryadokOtpravki.runInOrder(z.id, send);
                    } else {
                        send.run();
                    }

                    GotovoeBlyudo blyudo;
                    try {
                        while (true) {
                            if (stop.stopping.get() && !k.gracefulShutdown) {
                                throw new CancellationException("stopping");
                            }
                            try {
                                blyudo = t.signalGotovnosti.get(250, TimeUnit.MILLISECONDS);
                                break;
                            } catch (TimeoutException ignored) {
                            }
                        }
                    } catch (ExecutionException e) {
                        Log.logZakaz(k, z.id, "Waiter-%d: order #%d failed: %s",
                                idOficianta, z.id, String.valueOf(e.getCause()));
                        m.unregisterTicket(z.id);
                        continue;
                    }

                    int deliveryMs = ThreadLocalRandom.current().nextInt(k.deliveryMinMs, k.deliveryMaxMs + 1);
                    if (deliveryMs > 0) Thread.sleep(deliveryMs);

                    Log.logZakaz(k, z.id, "Waiter-%d delivered order #%d to table %d (%s).",
                            idOficianta, blyudo.zakaz.id, blyudo.zakaz.stol, blyudo.zakaz.blyudo);

                    m.dostavleno(blyudo.zakaz, t);
                    m.unregisterTicket(z.id);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    static final class Kuhnya {
        final BlockingQueue<Talon> ocheredKuhni;
        final ThreadPoolExecutor pulPovarov;
        final Sequencer poryadokVydachi;
        final Konfig k;
        final StopToken stop;
        final Metrix m;
        final ConcurrentHashMap<Long, Talon> registry;

        Kuhnya(BlockingQueue<Talon> ocheredKuhni,
               ThreadPoolExecutor pulPovarov,
               Sequencer poryadokVydachi,
               Konfig k,
               StopToken stop,
               Metrix m) {
            this.ocheredKuhni = ocheredKuhni;
            this.pulPovarov = pulPovarov;
            this.poryadokVydachi = poryadokVydachi;
            this.k = k;
            this.stop = stop;
            this.m = m;
            this.registry = m.registry;
        }

        void runDispatcher() {
            Log.nastroiki(k);
            try {
                while (true) {
                    Talon t = ocheredKuhni.take();
                    if (t.poison) {
                        Log.logAlways("Kitchen dispatcher received stop signal.");
                        break;
                    }

                    m.observeKitchenSize(ocheredKuhni.size());
                    m.observeCookQueueSize(pulPovarov.getQueue().size());

                    pulPovarov.execute(() -> gotovit(t));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                pulPovarov.shutdown();
                try {
                    if (!pulPovarov.awaitTermination(k.shutdownAwaitSeconds, TimeUnit.SECONDS)) {
                        pulPovarov.shutdownNow();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    pulPovarov.shutdownNow();
                }
                Log.logAlways("Kitchen stopped.");
            }
        }

        void gotovit(Talon t) {
            Zakaz z = t.zakaz;
            try {
                t.nachaloGotovkiNanos = System.nanoTime();
                Log.logZakaz(k, z.id, "Cooking started for order #%d (%s).", z.id, z.blyudo);

                Thread.sleep(z.blyudo.cookMs(k));

                t.konecGotovkiNanos = System.nanoTime();
                GotovoeBlyudo g = new GotovoeBlyudo(z);

                Runnable handoff = () -> {
                    t.signalGotovnosti.complete(g);
                    Log.logZakaz(k, z.id, "Cooking finished for order #%d (%s).", z.id, z.blyudo);
                };

                if (k.strictFifoDeliver) {
                    poryadokVydachi.runInOrder(z.id, handoff);
                } else {
                    handoff.run();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                Runnable fail = () -> t.signalGotovnosti.completeExceptionally(e);
                if (k.strictFifoDeliver) {
                    poryadokVydachi.runInOrder(z.id, fail);
                } else {
                    fail.run();
                }
            } catch (Exception ex) {
                Runnable fail = () -> t.signalGotovnosti.completeExceptionally(ex);
                if (k.strictFifoDeliver) {
                    poryadokVydachi.runInOrder(z.id, fail);
                } else {
                    fail.run();
                }
            }
        }

        void otmenitVseOzhidaniya() {
            for (Map.Entry<Long, Talon> e : registry.entrySet()) {
                Talon t = e.getValue();
                t.signalGotovnosti.completeExceptionally(new CancellationException("force stop"));
            }
        }
    }

    static final class Sequencer {
        private final ReentrantLock lock = new ReentrantLock(true);
        private final Condition condition = lock.newCondition();
        private long next;

        Sequencer(long start) {
            this.next = start;
        }

        void runInOrder(long id, Runnable action) {
            boolean interrupted = false;
            lock.lock();
            try {
                while (id != next) {
                    try {
                        condition.await();
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                action.run();
                next++;
                condition.signalAll();
            } finally {
                lock.unlock();
                if (interrupted) Thread.currentThread().interrupt();
            }
        }
    }

    static final class QueueUtil {
        static <T> boolean putWithPolicy(BlockingQueue<T> q, T item, long timeoutMs) {
            try {
                if (timeoutMs <= 0) {
                    q.put(item);
                    return true;
                }
                return q.offer(item, timeoutMs, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    static final class BlockingRejectedExecutionHandler implements RejectedExecutionHandler {
        final long timeoutMs;

        BlockingRejectedExecutionHandler(long timeoutMs) {
            this.timeoutMs = timeoutMs;
        }

        @Override
        public void rejectedExecution(Runnable r, ThreadPoolExecutor executor) {
            try {
                if (executor.isShutdown()) {
                    throw new RejectedExecutionException("Executor is shutdown");
                }
                if (timeoutMs <= 0) {
                    executor.getQueue().put(r);
                    return;
                }
                boolean ok = executor.getQueue().offer(r, timeoutMs, TimeUnit.MILLISECONDS);
                if (!ok) {
                    throw new RejectedExecutionException("Timed out while enqueueing task");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RejectedExecutionException(e);
            }
        }
    }

    static final class NamedThreadFactory implements ThreadFactory {
        private final String base;
        private final AtomicLong seq = new AtomicLong(1);

        NamedThreadFactory(String base) {
            this.base = base;
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(r);
            t.setName(base + "-" + seq.getAndIncrement());
            t.setDaemon(false);
            return t;
        }
    }

    static final class Metrix {
        final Konfig k;

        final LongAdder razmeshcheno = new LongAdder();
        final LongAdder dostavleno = new LongAdder();

        final LongAdder sumLeadTimeNanos = new LongAdder();
        final LongAdder sumCookTimeNanos = new LongAdder();
        final LongAdder sumWaitKitchenNanos = new LongAdder();

        final AtomicInteger maxIncoming = new AtomicInteger(0);
        final AtomicInteger maxKitchen = new AtomicInteger(0);
        final AtomicInteger maxCookQueue = new AtomicInteger(0);

        final ConcurrentHashMap<Long, Talon> registry = new ConcurrentHashMap<>();

        Metrix(Konfig k) {
            this.k = k;
        }

        void observeIncomingSize(int v) {
            maxIncoming.accumulateAndGet(v, Math::max);
        }

        void observeKitchenSize(int v) {
            maxKitchen.accumulateAndGet(v, Math::max);
        }

        void observeCookQueueSize(int v) {
            maxCookQueue.accumulateAndGet(v, Math::max);
        }

        void registerTicket(Talon t) {
            if (!k.collectStats) return;
            registry.put(t.zakaz.id, t);
            razmeshcheno.increment();
        }

        void unregisterTicket(long id) {
            if (!k.collectStats) return;
            registry.remove(id);
        }

        void dostavleno(Zakaz z, Talon t) {
            if (!k.collectStats) return;

            long now = System.nanoTime();
            long lead = now - z.sozdanoNanos;
            sumLeadTimeNanos.add(lead);

            long cook = (t.nachaloGotovkiNanos > 0 && t.konecGotovkiNanos > 0) ? (t.konecGotovkiNanos - t.nachaloGotovkiNanos) : 0;
            sumCookTimeNanos.add(Math.max(0, cook));

            long waitK = (t.otpravlenoNaKuhnyuNanos > 0 && t.nachaloGotovkiNanos > 0) ? (t.nachaloGotovkiNanos - t.otpravlenoNaKuhnyuNanos) : 0;
            sumWaitKitchenNanos.add(Math.max(0, waitK));

            dostavleno.increment();
        }

        void itog(long itogoZakazov, ThreadPoolExecutor pulPovarov) {
            long delivered = dostavleno.sum();
            long placed = razmeshcheno.sum();

            double avgLeadMs = delivered > 0 ? (sumLeadTimeNanos.sum() / 1_000_000.0) / delivered : 0.0;
            double avgCookMs = delivered > 0 ? (sumCookTimeNanos.sum() / 1_000_000.0) / delivered : 0.0;
            double avgWaitKitchenMs = delivered > 0 ? (sumWaitKitchenNanos.sum() / 1_000_000.0) / delivered : 0.0;

            Log.logAlways("----- STATS -----");
            Log.logAlways("Placed tickets: %d", placed);
            Log.logAlways("Delivered: %d", delivered);
            Log.logAlways("Avg lead time (ms): %.2f", avgLeadMs);
            Log.logAlways("Avg cook time (ms): %.2f", avgCookMs);
            Log.logAlways("Avg wait before cook (ms): %.2f", avgWaitKitchenMs);
            Log.logAlways("Max IncomingQueue: %d", maxIncoming.get());
            Log.logAlways("Max KitchenQueue: %d", maxKitchen.get());
            Log.logAlways("Max CookPoolQueue: %d", maxCookQueue.get());
            Log.logAlways("CookPool active: %d, queued: %d", pulPovarov.getActiveCount(), pulPovarov.getQueue().size());
            Log.logAlways("Planned orders cap: %d", itogoZakazov);
            Log.logAlways("-----------------");
        }
    }

    static final class Log {
        private static final Object LOCK = new Object();
        private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
        private static volatile boolean verbose = true;
        private static volatile int eachN = 1;

        static void nastroiki(Konfig k) {
            verbose = k.verboseLog;
            eachN = Math.max(1, k.logEveryNOrders);
        }

        static void logZakaz(Konfig k, long orderId, String format, Object... args) {
            if (!verbose) return;
            if (orderId % eachN != 0) return;
            logAlways(format, args);
        }

        static void logAlways(String format, Object... args) {
            String msg = String.format(format, args);
            String line = String.format("%s [%s] %s",
                    LocalTime.now().format(FMT),
                    Thread.currentThread().getName(),
                    msg);
            synchronized (LOCK) {
                System.out.println(line);
            }
        }
    }
}
