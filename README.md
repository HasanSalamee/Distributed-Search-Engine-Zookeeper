# Distributed Search Engine (TF-IDF) using Apache ZooKeeper 🚀

A robust, scalable distributed search engine built with Java, leveraging **Apache ZooKeeper** for cluster coordination, leader election, and service discovery. The system implements the **TF-IDF (Term Frequency-Inverse Document Frequency)** algorithm to rank documents across multiple nodes.

## 🏗 System Architecture

The project follows a **Leader-Worker (Master-Slave)** architecture:

* **Leader Node:** Acts as the system gateway. It receives search queries, distributes tasks to active workers, aggregates statistical results, and computes the final ranking.
* **Worker Nodes:** Responsible for local data processing. Each worker monitors its own document directory and calculates **TF (Term Frequency)** for requested terms independently.

## 🛠 Tech Stack

* **Java 17**: Core programming language.
* **Apache ZooKeeper**: For high-availability coordination and leader election.
* **Java HTTP Server/Client**: Low-latency communication between nodes.
* **Maven**: Dependency and project lifecycle management.

## 🚀 Getting Started

### 1. Prerequisites

Ensure **ZooKeeper** is running on your server/VM:

```bash
# Default connection string in code: 192.168.43.10:2181
zkServer start

```

### 2. Build the Project

Compile and package the application using Maven:

```bash
mvn clean install

```

### 3. Run the Cluster

Launch the **Leader** (e.g., on port 8080):

```bash
java -jar target/TF-IDF-1.0-SNAPSHOT.jar 8080

```

Launch the **Workers** on different ports:

```bash
java -jar target/TF-IDF-1.0-SNAPSHOT.jar 8081
java -jar target/TF-IDF-1.0-SNAPSHOT.jar 8082

```

## 🔍 Usage

Submit a search query via the Leader's API:
`http://localhost:9000/search?terms=java,distributed,system`

---

**Developed by: Hasan**
