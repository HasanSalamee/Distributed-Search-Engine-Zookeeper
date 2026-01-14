package cluster.management;

import org.apache.zookeeper.*;
import org.apache.zookeeper.data.Stat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ServiceRegistry implements Watcher {
    private static final String REGISTRY_ZNODE = "/service_registry";
    private final ZooKeeper zooKeeper;
    private String currentZnode = null;
    private List<String> allServiceAddresses = null;

    public ServiceRegistry(ZooKeeper zooKeeper) {
        this.zooKeeper = zooKeeper;
        createServiceRegistryZnode();
    }

    private void createServiceRegistryZnode() {
        try {
            if (zooKeeper.exists(REGISTRY_ZNODE, false) == null) {
                zooKeeper.create(REGISTRY_ZNODE, new byte[]{}, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            }
        } catch (KeeperException | InterruptedException e) { e.printStackTrace(); }
    }

    public void registerToCluster(String metadata) throws KeeperException, InterruptedException {
        if (this.currentZnode != null) return;
        this.currentZnode = zooKeeper.create(REGISTRY_ZNODE + "/n_", metadata.getBytes(),
                ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
        System.out.println("Registered to cluster: " + metadata);
    }

    public void unregisterFromCluster() {
        try {
            if (currentZnode != null && zooKeeper.exists(currentZnode, false) != null) {
                zooKeeper.delete(currentZnode, -1);
            }
        } catch (KeeperException | InterruptedException e) { e.printStackTrace(); }
    }

    public synchronized void registerForUpdates() {
        try { updateAddresses(); } catch (KeeperException | InterruptedException e) { e.printStackTrace(); }
    }

    private synchronized void updateAddresses() throws KeeperException, InterruptedException {
        List<String> workerZnodes = zooKeeper.getChildren(REGISTRY_ZNODE, this);
        List<String> addresses = new ArrayList<>(workerZnodes.size());
        for (String workerZnode : workerZnodes) {
            String workerFullPath = REGISTRY_ZNODE + "/" + workerZnode;
            Stat stat = zooKeeper.exists(workerFullPath, false);
            if (stat == null) continue;
            byte[] addressBytes = zooKeeper.getData(workerFullPath, false, stat);
            addresses.add(new String(addressBytes));
        }
        this.allServiceAddresses = Collections.unmodifiableList(addresses);
        System.out.println("Cluster addresses: " + this.allServiceAddresses);
    }

    @Override
    public void process(WatchedEvent watchedEvent) {
        try { updateAddresses(); } catch (KeeperException | InterruptedException e) { e.printStackTrace(); }
    }
    public synchronized List<String> getAllServiceAddresses() throws KeeperException, InterruptedException {
        List<String> children = zooKeeper.getChildren(REGISTRY_ZNODE, false);
        List<String> addresses = new ArrayList<>();

        for (String child : children) {
            String childZnodePath = REGISTRY_ZNODE + "/" + child;
            Stat stat = zooKeeper.exists(childZnodePath, false);

            byte[] data = zooKeeper.getData(childZnodePath, false, stat);
            addresses.add(new String(data));
        }

        return addresses;
    }
}