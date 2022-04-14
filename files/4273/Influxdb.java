package keti.re.kr.seolzero.classifier;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;

import org.influxdb.InfluxDB;
import org.influxdb.InfluxDBFactory;
import org.influxdb.dto.BatchPoints;
import org.influxdb.dto.Point;

import org.json.simple.JSONObject;
import org.json.simple.parser.JSONParser;
import org.json.simple.parser.ParseException;

import com.jsoniter.any.Any;

public class Influxdb {
	InfluxDB influxDB; 
	String dbName;   
	Point.Builder builder;
	BatchPoints.Builder batchBuilder;
	private SimpleDateFormat format; 

	Influxdb(){
//		this.influxDB = InfluxDBFactory.connect("http://influx:8086");
//		this.dbName = "dbclass";

		this.format = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSS");
		this.format.setTimeZone(TimeZone.getTimeZone("UTC"));
	}

	public Point createPoint(String ae, String container, Any con) throws ParseException, java.text.ParseException {
		Point point;
		JSONParser jParser = new JSONParser();

		this.builder = Point.measurement(ae);
		JSONObject jcon = (JSONObject) jParser.parse(con.toString());
		//		System.out.println("jcon: "+con);

		ArrayList<String> keys = new ArrayList<String> (con.keys());

		for(String key : keys) {
			if(jcon.get(key) instanceof String) {

				if(key.equals("time")) {
					Date TimeParse = this.format.parse((String) jcon.get(key));
					this.builder.time(TimeParse.getTime(), TimeUnit.MILLISECONDS);
				}else {
					this.builder.addField(key, (String) jcon.get(key));
				}

			} else if(jcon.get(key) instanceof Double) {

				this.builder.addField(key, (Double) jcon.get(key));

			}else if(jcon.get(key) instanceof Long) {

				this.builder.addField(key, (Long) jcon.get(key));

			}else {
				System.out.println("else type");
			}
		}

		//this.builder.time(TimeParse.getTime(), TimeUnit.MILLISECONDS);
		this.builder.addField("container", (String) container);
		point = builder.build();
		//System.out.println("point: "+point);
		return point;
	}   

	/* point(con 1개)를 influxdb로 전송*/
	public void send(String ae, String container, Any con) throws ParseException, java.text.ParseException {
		Point point = this.createPoint(ae, container, con);
		influxDB.write(dbName, "autogen", point);
	}

}
