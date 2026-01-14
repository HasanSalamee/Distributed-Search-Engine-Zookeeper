package cluster;

import cluster.management.LeaderElection;
import cluster.management.OnElectionAction;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooKeeper;
import cluster.management.ServiceRegistry;
import java.io.IOException;

public class Application implements Watcher {
    private static final String address = "192.168.43.10:2181";
    private static final int SESSION_TIMEOUT = 3000;
    private static final int DEFAULT_PORT = 8080;
    private ZooKeeper zooKeeper;

    public static void main(String[] args) throws Exception {
        int currentServerPort = args.length == 1 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        Application application = new Application();
        ZooKeeper zk = application.connectToZookeeper();

        ServiceRegistry serviceRegistry = new ServiceRegistry(zk);
        OnElectionAction onElectionAction = new OnElectionAction(serviceRegistry, currentServerPort);

        LeaderElection leaderElection = new LeaderElection(zk, onElectionAction);
        leaderElection.volunteerForLeadership();
        leaderElection.reelectLeader();
        application.run();
        application.close();
    }

    public ZooKeeper connectToZookeeper() throws IOException, InterruptedException {
        this.zooKeeper = new ZooKeeper(address, SESSION_TIMEOUT, this);
        int timeout = 0;
        while (zooKeeper.getState() != ZooKeeper.States.CONNECTED && timeout < 10) {
            Thread.sleep(500);
            timeout++;
            System.out.println("Trying to connect... State: " + zooKeeper.getState());
        }
        return zooKeeper;
    }

    public void run() throws InterruptedException {
        synchronized (zooKeeper) { zooKeeper.wait(); }
    }

    public void close() throws InterruptedException { zooKeeper.close(); }

    @Override
    public void process(WatchedEvent watchedEvent) {
        if (watchedEvent.getState() == Event.KeeperState.SyncConnected) {
            System.out.println("Connected to ZooKeeper");
        } else if (watchedEvent.getState() == Event.KeeperState.Disconnected) {
            synchronized (zooKeeper) {
                zooKeeper.notifyAll();
            }
        }
    }
}