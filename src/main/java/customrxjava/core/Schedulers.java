package customrxjava.core;

import customrxjava.schedulers.ComputationScheduler;
import customrxjava.schedulers.IOThreadScheduler;
import customrxjava.schedulers.Scheduler;
import customrxjava.schedulers.SingleThreadScheduler;

public class Schedulers {
    private static final Scheduler IO = new IOThreadScheduler();
    private static final Scheduler COMPUTATION = new ComputationScheduler();
    private static final Scheduler SINGLE = new SingleThreadScheduler();

    public static Scheduler io() {
        return IO;
    }

    public static Scheduler computation() {
        return COMPUTATION;
    }

    public static Scheduler single() {
        return SINGLE;
    }
}
