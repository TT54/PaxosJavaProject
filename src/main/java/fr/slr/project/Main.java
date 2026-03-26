package fr.slr.project;

import akka.actor.ActorRef;
import akka.actor.ActorSystem;

import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLongArray;


public class Main {

    public static int N = 30;
    public static int F = 14;
    public static double CRASH_PROBABILITY = 0.1;
    public static int TIME_OUT = 200;
    public static int REPROPOSE_DELAY = 0;
    public static AtomicLongArray decidedTimes;

    private static ActorSystem system;
    private static final AtomicBoolean resultPrinted = new AtomicBoolean(false);
    private static long beginTime;

    public static void main(String[] args) throws InterruptedException {
        if(args.length == 5){
            N = Integer.parseInt(args[0]);
            F = Integer.parseInt(args[1]);
            CRASH_PROBABILITY = Double.parseDouble(args[2]);
            TIME_OUT = Integer.parseInt(args[3]);
            REPROPOSE_DELAY = Integer.parseInt(args[4]);
        }
        decidedTimes = new AtomicLongArray(N);

        // Instantiate an actor system
        system = ActorSystem.create("system");
        system.log().info("N: " + N + ", F: " + F + ", Crash Probability: " + CRASH_PROBABILITY + ", Time Out: " + TIME_OUT + " ms, Repropose Delay: " + REPROPOSE_DELAY);

        List<ActorRef> references = new ArrayList<>();

        for (int i = 0; i < N; i++) {
            // Instantiate processes
            final ActorRef a = system.actorOf(Process.createActor(i, N, references), "" + i);
            references.add(a);
        }

        List<ActorRef> toCrash = new ArrayList<>(references);
        Collections.shuffle(toCrash);
        for(int i = 0; i < F; i++){
            system.log().debug("Process " + toCrash.get(i).path().name() + " will crash");
            toCrash.get(i).tell(new Process.CrashMessage(), ActorRef.noSender());
        }

        beginTime = System.currentTimeMillis();
        for(ActorRef ref : references){
            ref.tell(new Process.StartMessage(), ActorRef.noSender());
        }

        Thread.sleep(TIME_OUT);
        int leaderIndex = F + new Random().nextInt(N - F);
        for(int i = 0; i < N; i++){
            if(i != leaderIndex) {
                toCrash.get(i).tell(new Process.HoldMessage(), ActorRef.noSender());
            }
        }
        system.log().info("Leader: " + leaderIndex);
    }

    public static void stop(){
        if(resultPrinted.compareAndSet(false, true)) {
            long lowestDecisionTime = Long.MAX_VALUE;
            for(int i = 0; i < N; i++){
                long time = decidedTimes.get(i);
                if(time > 0) {
                    lowestDecisionTime = Math.min(lowestDecisionTime, time);
                }
            }
            // We cannot use the system logger here because the system is terminating, leading to some messages not being printed
            System.out.println("Fastest Decision Time : " + (lowestDecisionTime - beginTime) + " ms");
            system.terminate();
            System.exit(0);
        }
    }
}
