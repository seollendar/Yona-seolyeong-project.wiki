package keti.seolzero.JavaPreprocessing;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.log4j.varia.NullAppender;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ConsumerWithMultiThread {
	private static String TOPIC_NAME = "testp5"; 
	private static String GROUP_ID = "multiThreadgroup";
	private static String BOOTSTRAP_SERVERS = "10.252.73.97:9092"; 
	private static int CONSUMER_COUNT = 5;
	private static List<ConsumerWorkerPreprocSavetxt> workerThreads = new ArrayList<ConsumerWorkerPreprocSavetxt>();

	public static void main(String[] args) {
		org.apache.log4j.BasicConfigurator.configure(new NullAppender());
		Runtime.getRuntime().addShutdownHook(new ShutdownThread());
		Properties configs = new Properties();
		configs.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
		configs.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
		configs.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		configs.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
		configs.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
		configs.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); //earliest latest
		

		ExecutorService executorService = Executors.newCachedThreadPool();
		for (int i = 0; i < CONSUMER_COUNT; i++) {
			ConsumerWorkerPreprocSavetxt worker = new ConsumerWorkerPreprocSavetxt(configs, TOPIC_NAME, i);
			workerThreads.add(worker);
			executorService.execute(worker);
		}
	}

	static class ShutdownThread extends Thread {
		public void run() {
			System.out.println("Shutdown");
		}
	}
}