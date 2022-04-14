package keti.re.kr.seolzero.classifier;

import org.apache.ibatis.io.Resources;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.influxdb.dto.BatchPoints;
import org.influxdb.dto.Point;

import com.jsoniter.JsonIterator;
import com.jsoniter.any.Any;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Properties;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.text.ParseException;
import org.influxdb.InfluxDB;
import org.influxdb.InfluxDBFactory;
import org.influxdb.dto.Point;
import java.util.Properties;

public class ConsumerWorkerPropertiesBatch implements Runnable {

	private Properties prop;
	private String topic;
	private String threadName;
	private KafkaConsumer<String, String> consumer;
	private SimpleDateFormat format;    

	BatchPoints batchPoints;
	Point.Builder builder;

	private String INFLUX_SERVER_IP;
	private String POSTGIS_SERVER_IP;

	private String postgis_url; //"jdbc:postgresql://10.0.2.4/spatiodata"
	private String user = "postgres";
	private String password = "keti123";
	private Connection conn;
	private Statement stmnt;

	String influx_url;
	InfluxDB influxDB;
	String dbName = "notiflow";
	
	ConsumerWorkerPropertiesBatch(Properties prop, String topic, int number, String INFLUX_SERVER_IP, String POSTGIS_SERVER_IP) {
		this.prop = prop;
		this.topic = topic;
		this.threadName = "consumer-thread-" + number;
		this.INFLUX_SERVER_IP = INFLUX_SERVER_IP;
		this.POSTGIS_SERVER_IP = POSTGIS_SERVER_IP;

		this.format = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS");
		this.format.setTimeZone(TimeZone.getTimeZone("UTC"));
		
		this.influx_url = "http://"+INFLUX_SERVER_IP+":8086";
		this.influxDB = InfluxDBFactory.connect(influx_url);
		
		this.postgis_url = "jdbc:postgresql://"+POSTGIS_SERVER_IP+"/spatiodata";
		try {
			this.conn = DriverManager.getConnection(postgis_url, user, password);
			this.stmnt = conn.createStatement();
		} catch (SQLException e) {			
			System.out.println("postgres E: " + e.getMessage());
		}

	}

	
	public void run() {
			
		System.out.println("influx_url: "+influx_url);
		System.out.println("postgis_url: "+postgis_url);
		
		
		Postgresql Postgresql = new Postgresql();
		Influxdb influx = new Influxdb();

		Properties ContainerProperties = new Properties();		
		FileInputStream ContainerPropertiesFile;
		String ContainerPropertiespath = "container.properties"; //C://eclipsework/classifier/src/main/java/config/container.properties

		try {
			ContainerPropertiesFile = new FileInputStream(ContainerPropertiespath);
			ContainerProperties.load(ContainerPropertiesFile);
		} catch (IOException e1) {
			System.out.println("[containerProperties read error]"+ e1);
		}

		consumer = new KafkaConsumer<String, String>(prop);
		consumer.subscribe(Arrays.asList(topic));

		try {
			System.out.println("== classify Module == "+ threadName +" ==");

			while (true) {

				ConsumerRecords<String, String> records = consumer.poll(1000);
				BatchPoints.Builder batchBuilder = BatchPoints
						.database(dbName)
						.retentionPolicy("autogen");

				for (ConsumerRecord<String, String> record : records) {

					Any jsonObject = JsonIterator.deserialize(record.value());
					Any conObject = jsonObject.get("m2m:sgn").get("nev").get("rep").get("m2m:cin").get("con"); //if문으로 있는지 없는지 확인코드 필요 

					/* split device AE, container */
					String sur = jsonObject.get("m2m:sgn").get("sur").toString();
					String[] surSplitArray = sur.split("/");
					String AE = surSplitArray[4];        
					String container = surSplitArray[5]; //if문으로 있는지 없는지 확인코드 필요 

					/*container가 properties에 등록된 container인지 확인*/
					if(ContainerProperties.get(container) != null) {
						if(ContainerProperties.get(container).equals("location")) {	
							System.out.println("notnull location");
							String sql = Postgresql.createSQL(AE, container, conObject);
							stmnt.addBatch(sql);
							Point point = influx.createPoint(AE, container, conObject);
							batchBuilder.point(point);
						}else if(ContainerProperties.get(container).equals("timeseries")) {
							Point point = influx.createPoint(AE, container, conObject);
							batchBuilder.point(point);        	
						}else {
							System.out.println("unnamed container");
						}
					}else {
						System.out.println("null pass");
					}

				}//for

				stmnt.executeBatch();
				influxDB.write(batchBuilder.build());

			}//while

		} catch (WakeupException e) {
			System.out.println(threadName + " trigger WakeupException");
		} catch (org.json.simple.parser.ParseException e) {
			System.out.println("[org.json.simple.parser.ParseException]" + e);
//			e.printStackTrace();
		} catch (ParseException e) {
			System.out.println("[ParseException]" + e);
//			e.printStackTrace();
		} catch (SQLException e) {
			System.out.println("[SQLException]" + e);
//			e.printStackTrace();
		} finally {
			System.out.println(threadName + " gracefully shutdown");
		}
		
	
	}

	public void shutdown() {
		consumer.wakeup();
	}

	
}
