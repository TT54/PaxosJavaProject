package fr.slr.project;

import akka.actor.ActorRef;
import akka.actor.Props;
import akka.actor.UntypedAbstractActor;
import akka.event.Logging;
import akka.event.LoggingAdapter;
import scala.concurrent.duration.Duration;

import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

public class Process extends UntypedAbstractActor {
    private final LoggingAdapter log = Logging.getLogger(getContext().getSystem(), this);// Logger attached to actor
    private final int n;                        // number of processes
    private final int id;                       // id of current process
    private final List<ActorRef> processesList; // other processes' references

    private int proposal = -1;
    private int readBallot = 0;
    private int ballot;
    private int imposeBallot;
    private int estimate = -1;
    private State[] states;
    private Set<Integer> filledStates;

    private final Set<Integer> receivedAcks = new HashSet<>();
    private int lastAbortBallot = -1;
    private boolean decided = false;
    private boolean faulty = false;
    private boolean crashed = false;
    private boolean holding = false;
    private int valueToPropose;

    private long endTime;

    public Process(int id, int nb, List<ActorRef> processesList) {
        n = nb;
        this.id = id;
        this.processesList = processesList;

        this.ballot = id - nb;
        this.readBallot = id - nb;
        this.states = new State[nb];
        this.filledStates = new HashSet<>();
    }

    @Override
    public String toString() {
        return "Process{" + "id=" + id ;
    }

    public static Props createActor(int id, int nb, List<ActorRef> processesList) {
        return Props.create(Process.class, () -> {
            return new Process(id, nb, processesList);
        });
    }

    private void sendToAll(Object message){
        for(ActorRef actor : processesList){
            actor.tell(message, this.getSelf());
        }
    }

    public void propose(int v){
        if(decided){
            log.debug("Process " + self().path().name() + " has already decided, will not propose value " + v);
            return;
        }
        if(holding) {
            log.debug("Process " + self().path().name() + " is holding, will not propose value " + v);
            return;
        }
        this.proposal = v;
        this.ballot = ballot + n;
        this.receivedAcks.clear();
        this.states = new State[this.n];
        this.filledStates = new HashSet<>();
        this.sendToAll(new ReadMessage(this.ballot));
    }

    private void onReceiveRead(ReadMessage readMessage){
        if(this.readBallot > readMessage.ballot || this.imposeBallot > readMessage.ballot){
            this.getSender().tell(new AbortMessage(this.id, readMessage.ballot), this.getSelf());
        } else {
            this.readBallot = readMessage.ballot;
            this.getSender().tell(new GatherMessage(this.id, readMessage.ballot, this.imposeBallot, this.estimate), this.getSelf());
        }
    }

    private void onReceiveAbort(AbortMessage abortMessage){
        if(abortMessage.ballot == this.ballot && this.lastAbortBallot != this.ballot) {
            log.debug("Process " + self().path().name() + " received Abort for ballot " + abortMessage.ballot + " from process " + abortMessage.sender);
            this.lastAbortBallot = this.ballot;
            this.decide(-1, true);
        }
    }

    private void onReceiveGather(GatherMessage gatherMessage){
        if(gatherMessage.ballot == this.ballot) {
            this.states[gatherMessage.senderId] = new State(gatherMessage.est, gatherMessage.estBallot);
            this.filledStates.add(gatherMessage.senderId);

            if(this.filledStates.size() == n / 2 + 1){
                this.onMajorityOfStatesFilled();
            }
        }
    }

    private void onMajorityOfStatesFilled(){
        log.debug("Process " + self().path().name() + " received majority of Gather messages for ballot " + this.ballot);
        int estBallot = -1;
        int est = -1;
        for(State s : states){
            if(s != null && s.estBallot > estBallot){
                estBallot = s.estBallot;
                est = s.est;
            }
        }
        if(estBallot > 0){
            this.proposal = est;
        }
        this.sendToAll(new ImposeMessage(this.ballot, this.proposal));
    }

    private void onReceiveImpose(ImposeMessage imposeMessage){
        if(this.readBallot > imposeMessage.ballot || this.imposeBallot > imposeMessage.ballot){
            this.getSender().tell(new AbortMessage(this.id, imposeMessage.ballot), this.getSelf());
        } else {
            this.imposeBallot = imposeMessage.ballot;
            this.estimate = imposeMessage.proposal;
            this.getSender().tell(new AckMessage(this.id, imposeMessage.ballot), this.getSelf());
        }
    }

    private void onReceiveAck(AckMessage ackMessage){
        if(this.ballot == ackMessage.ballot && receivedAcks.add(ackMessage.senderId)){
            if (receivedAcks.size() == n / 2 + 1) {
                this.onReceiveAckFromMajority();
            }
        }
    }

    private void onReceiveAckFromMajority(){
        log.debug("Process " + self().path().name() + " received majority of Ack messages for ballot " + this.ballot);
        if(this.decided) return;
        endTime = System.currentTimeMillis();
        this.sendToAll(new DecideMessage(this.proposal));
        this.decided = true;
        this.decide(this.proposal, false);
    }

    private void onReceiveDecide(DecideMessage decideMessage){
        if(this.decided) return;
        endTime = System.currentTimeMillis();
        this.sendToAll(new DecideMessage(decideMessage.v));
        this.decided = true;
        this.decide(decideMessage.v, false);
    }

    private void decide(int value, boolean aborted){
        if(aborted){
            if(Main.REPROPOSE_DELAY > 0) {
                this.getContext().getSystem().getScheduler().scheduleOnce(
                        Duration.create(Main.REPROPOSE_DELAY + new Random().nextInt(Main.REPROPOSE_DELAY), TimeUnit.MILLISECONDS),
                        getSelf(),
                        new SendPropose(),
                        this.getContext().dispatcher(),
                        getSelf()
                );
            } else{
                this.propose(this.valueToPropose);
            }
        } else {
            log.info("Process " + self().path().name() + " decided value " + value);
            Main.decidedTimes.set(this.id, endTime);
            Main.stop();
        }
    }

    @Override
    public void onReceive(Object message) {
        if(this.crashed) return;
        if(this.faulty){
            if(Math.random() < Main.CRASH_PROBABILITY){
                log.debug("Process " + self().path().name() + " has crashed");
                this.crashed = true;
                return;
            }
        }

        if(message instanceof CrashMessage){
            this.faulty = true;
        } else if(message instanceof StartMessage){
            this.valueToPropose = new Random().nextInt(2);
            log.debug("Process " + self().path().name() + " starts with value " + this.valueToPropose);
            this.propose(this.valueToPropose);
        } else if(message instanceof HoldMessage) {
            this.holding = true;
        } else if(message instanceof SendPropose){
            this.propose(this.valueToPropose);
        } else if (message instanceof ReadMessage) {
            this.onReceiveRead((ReadMessage) message);
        } else if(message instanceof AbortMessage){
            this.onReceiveAbort((AbortMessage) message);
        } else if(message instanceof GatherMessage){
            this.onReceiveGather((GatherMessage) message);
        } else if(message instanceof ImposeMessage){
            this.onReceiveImpose((ImposeMessage) message);
        } else if(message instanceof AckMessage){
            this.onReceiveAck((AckMessage) message);
        } else if(message instanceof DecideMessage){
            this.onReceiveDecide((DecideMessage) message);
        }
    }

    private static class ReadMessage{
        private final int ballot;

        public ReadMessage(int ballot) {
            this.ballot = ballot;
        }

        @Override
        public String toString() {
            return "ReadMessage{" +
                    "ballot=" + ballot +
                    '}';
        }
    }

    private static class AbortMessage{
        private final int sender;
        private final int ballot;

        public AbortMessage(int sender, int ballot) {
            this.sender = sender;
            this.ballot = ballot;
        }

        @Override
        public String toString() {
            return "AbortMessage{" +
                    "ballot=" + ballot +
                    '}';
        }
    }

    private static class GatherMessage{

        private final int senderId;
        private final int ballot;
        private final int estBallot;
        private final int est;

        public GatherMessage(int senderId, int ballot, int estBallot, int est) {
            this.senderId = senderId;
            this.ballot = ballot;
            this.estBallot = estBallot;
            this.est = est;
        }

        @Override
        public String toString() {
            return "GatherMessage{" +
                    "senderId=" + senderId +
                    ", ballot=" + ballot +
                    ", estBallot=" + estBallot +
                    ", est=" + est +
                    '}';
        }
    }

    private static class ImposeMessage{
        private final int ballot;
        private final int proposal;

        public ImposeMessage(int ballot, int proposal) {
            this.ballot = ballot;
            this.proposal = proposal;
        }

        @Override
        public String toString() {
            return "ImposeMessage{" +
                    "ballot=" + ballot +
                    ", proposal=" + proposal +
                    '}';
        }
    }

    private static class AckMessage{
        private final int senderId;
        private final int ballot;

        public AckMessage(int senderId, int ballot) {
            this.senderId = senderId;
            this.ballot = ballot;
        }

        @Override
        public String toString() {
            return "AckMessage{" +
                    "senderId=" + senderId +
                    ", ballot=" + ballot +
                    '}';
        }
    }

    private static class DecideMessage{
        private final int v;

        public DecideMessage(int v) {
            this.v = v;
        }

        @Override
        public String toString() {
            return "DecideMessage{" +
                    "v=" + v +
                    '}';
        }
    }

    public static class StartMessage{

    }

    public static class CrashMessage{

    }

    public static class HoldMessage{

    }

    public static class SendPropose{

    }

    public static class State{

        private final int est;
        private final int estBallot;

        public State(int est, int estBallot) {
            this.est = est;
            this.estBallot = estBallot;
        }
    }

}
