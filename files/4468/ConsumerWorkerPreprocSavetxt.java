package keti.seolzero.JavaPreprocessing;

import org.apache.ibatis.io.Resources;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import com.jsoniter.JsonIterator;
import com.jsoniter.any.Any;

import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.TimeZone;
import java.io.IOException;
import java.io.Reader;
import java.text.DecimalFormat;
import java.text.ParseException;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.Pipeline;

public class ConsumerWorkerPreprocSavetxt implements Runnable {
	private Properties prop;
	private String topic;
	private String threadName;
	private KafkaConsumer<String, String> consumer;
	List<Object> kafkaRecords = new ArrayList<Object>();


	int message_count = 0;
	int target_count = 0;
	int log_period = 1000;
	long startP, endP;
	FileOutputStream output;
	

	ConsumerWorkerPreprocSavetxt(Properties prop, String topic, int number) {
		this.prop = prop;
		this.topic = topic;
		this.threadName = "consumer-thread-" + number;
	}

	public void run() {
		consumer = new KafkaConsumer<String, String>(prop);
		consumer.subscribe(Arrays.asList(topic));

		SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS");
		format.setTimeZone(TimeZone.getTimeZone("GMT"));

		String resource = "config/container.properties";
		Properties properties = new Properties();
		try {
			Reader reader = Resources.getResourceAsReader(resource);
			properties.load(reader);
		} catch (IOException e1) {
			e1.printStackTrace();
		}

		/*REDIS*/
		JedisPoolConfig jedisPoolConfig = new JedisPoolConfig();
		JedisPool pool = new JedisPool(jedisPoolConfig, "localhost", 6379);

		DecimalFormat form = new DecimalFormat("#.###");
		
		
		/* output file */
		try {
			output = new FileOutputStream("out-"+threadName+".txt");
			//
		} catch (FileNotFoundException e1) {
			// TODO Auto-generated catch block
			e1.printStackTrace();
		} 

		try {
			
			String targetAE = null;
			String targetCon = null;
			boolean printFlag = false;
			boolean lastFlag = false;
			int retryNum = 0;
			boolean startFlag = false;

			while (true) {
				ConsumerRecords<String, String> records = consumer.poll(1);
								
				if(records.count() > 0 && !startFlag) {
					startP = System.currentTimeMillis();
					System.out.println("Processing Start : " + threadName);
					String printDataStart = message_count + ", " + startP + "\r\n";  
//					String printDataStart = "preprocess count, timestamp, AE, container, Location/Non-Location, previous latitude, previous longitude, previous time, "+"current latitude, current longitude, current time, "+"preprocesedSpeed(m/s), preprocesedDistance(m), preprocessedDirection"+ "\r\n" 
//											+ message_count + ", " + startP+ "\r\n"; 					
					output.write(printDataStart.getBytes());	
					startFlag = true;
				}
				

				if( retryNum > 50 && !lastFlag) {
					endP = System.currentTimeMillis();
					String printDataEnd =  message_count + ", " + endP + "\r\n";
					output.write(printDataEnd.getBytes());
					lastFlag = true;
				}
				if (startFlag && (records.count() == 0) ) {					
					retryNum++;					
				} else {
					retryNum = 0;
				}

				
				Jedis jedis = pool.getResource();
				Pipeline pipeline = jedis.pipelined();
				Pipeline pipeline2 = jedis.pipelined();
				int numGetcommand = 0;
				int targetNum = 0;

				for (ConsumerRecord<String, String> record : records) {
					
					message_count++;
					Any jsonObject = JsonIterator.deserialize(record.value());
					//System.out.println(jsonObject);
					/* split device AE, container */
					String sur = jsonObject.get("m2m:sgn").get("sur").toString();
					String[] surSplitArray = sur.split("/");

					String AE = surSplitArray[4];        
					String container = surSplitArray[5]; 
					if(properties.get(container).equals("location")) {			
						kafkaRecords.add(jsonObject);
						pipeline.get("previous_"+AE);
						numGetcommand++;
						if(message_count % log_period == 0 ) {
							targetAE = AE;
							targetCon = container;
							target_count = message_count;
							targetNum = numGetcommand;
							printFlag = true;
						}
					} else if(properties.get(container).equals("timeseries")) {
						if(message_count % log_period == 0 ) {
							endP = System.currentTimeMillis();
							String printDataEnd = message_count + ", " + endP + ", " + AE + ", " + container + " , Non-Location" + "\r\n";
							output.write(printDataEnd.getBytes());
						}
						//System.out.println("time container");            	
					} else {
						System.out.println("unnamed container");
					}
				} // for

				List<Object> results = pipeline.syncAndReturnAll();
				String targetPreprocessingSpeed = null ;
				String targetPreprocessingDistance = null;
				String targetPreprocessingDirection = null;
				double targetPreviousLatitude = 0;
				double targetPreviousLongitude = 0;
				long targetPreviousTimeParse = 0;
				double targetCurrentLatitude = 0;
				double targetCcurrentLongitude = 0;
				long targetCurrentTimeParse = 0;

				for(int i=0; i< results.size(); i++) { 
					if (results.get(i) == null) {
						Any kafkaRecordObj = (Any) kafkaRecords.get(i);
						Object kafkaRecordConObject = kafkaRecordObj.get("m2m:sgn").get("nev").get("rep").get("m2m:cin").get("con");
						String sur = kafkaRecordObj.get("m2m:sgn").get("sur").toString();
						String[] surSplitArray = sur.split("/");
						String AE = surSplitArray[4];

						pipeline2.set("previous_"+AE, kafkaRecordConObject.toString());

					} else {
						/*previousData*/
						Any PreviousConObject = JsonIterator.deserialize((String) results.get(i));
						double previousLatitude = PreviousConObject.get("latitude").toDouble();
						double previousLongitude = PreviousConObject.get("longitude").toDouble();
						String previousTime = PreviousConObject.get("time").toString();
						long previousTimeParse = (format.parse(previousTime)).getTime();

						/*CurrentData*/
						Any kafkaRecordObj = (Any) kafkaRecords.get(i);
						Any kafkaRecordConObject = kafkaRecordObj.get("m2m:sgn").get("nev").get("rep").get("m2m:cin").get("con");
						double currentLatitude = kafkaRecordConObject.get("latitude").toDouble();
						double currentLongitude = kafkaRecordConObject.get("longitude").toDouble();
						String currentTime = kafkaRecordConObject.get("time").toString();
						long currentTimeParse = (format.parse(currentTime)).getTime();

						/* split device AE, container */
						String sur = kafkaRecordObj.get("m2m:sgn").get("sur").toString();
						String[] surSplitArray = sur.split("/");
						String AE = surSplitArray[4];        

						/*preprocessing vectorizing*/
						double preprocessingSpeed = PreprocFunction.getSpeed(previousLatitude, previousLongitude, previousTimeParse, currentLatitude, currentLongitude, currentTimeParse);
						double preprocessingDistance = PreprocFunction.getDistance(previousLatitude, previousLongitude, currentLatitude, currentLongitude);
						double preprocessingDirection = PreprocFunction.getDirection(previousLatitude, previousLongitude, currentLatitude, currentLongitude);

						pipeline2.set("previous_"+AE, kafkaRecordConObject.toString());  

						if(i == (targetNum-1) && targetAE != null && targetAE.equals(AE)) {
							targetPreprocessingSpeed = form.format(preprocessingSpeed);
							targetPreprocessingDistance = form.format(preprocessingDistance);
							targetPreprocessingDirection = form.format(preprocessingDirection);
							targetPreviousLatitude = previousLatitude;
							targetPreviousLongitude = previousLongitude;
							targetPreviousTimeParse = previousTimeParse;
							targetCurrentLatitude = currentLatitude;
							targetCcurrentLongitude = currentLongitude;
							targetCurrentTimeParse = currentTimeParse;
						}

					}

				} //for
				kafkaRecords.clear();
				pipeline2.sync();
				jedis.close();

				if (printFlag) {
					endP = System.currentTimeMillis();
					String printData = target_count + ", " + endP +", "+ targetAE+ ", "+ targetCon + " ,Location, " + targetPreviousLatitude +", " + targetPreviousLongitude+", "  + targetPreviousTimeParse+", " + targetCurrentLatitude+", "+ targetCcurrentLongitude+", " + targetCurrentTimeParse+", "+ targetPreprocessingSpeed + ", "+ targetPreprocessingDistance + ", "+ targetPreprocessingDirection +"\r\n";
					output.write(printData.getBytes());
					targetAE = null;
					targetCon = null;
					printFlag = false;
				}

			} //while

		} catch (WakeupException e) {
			System.out.println(threadName + " trigger WakeupException");

		} catch (IOException e) {
			// TODO Auto-generated catch block
			e.printStackTrace();
		} catch (ParseException e1) {
			// TODO Auto-generated catch block
			e1.printStackTrace();
		} finally {
			System.out.println(threadName + " gracefully shutdown");
			try {
				output.close();
			} catch (IOException e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
			//consumer.close();  
		}
	}

	public void shutdown() {
		consumer.wakeup();

	}

}