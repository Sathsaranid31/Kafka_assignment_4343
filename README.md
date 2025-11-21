Kafka Avro Assignment 

    Start Zookeeper
 
cd kafka
.\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties


   Start Kafka Broker

cd kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties


   Maven Build
 
mvn clean compile


Run Producer

mvn exec:java "-Dexec.mainClass=Producer"


Run Consumer

mvn exec:java "-Dexec.mainClass=Consumer"


