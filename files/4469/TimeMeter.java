package keti.seolzero.timeMeter;

import java.awt.List;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileOutputStream;
import java.io.FileReader;
import java.io.IOException;
import java.text.DecimalFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.util.Collections;

public class TimeMeter {
	public static void main(String[] args) throws IOException {
		// TimeMeter threadNum 
		
		if ( args.length == 0 ) {
			System.out.println("Required to input threadNum(>0)");
			return;
		}
		
		//int threadNum = Integer.parseInt(args[0]);
		
		int threadNum = 5;
		BufferedReader outputFile = null;
		String[] lineArray = null;
		ArrayList<Long> timeList = new ArrayList<Long>();
		ArrayList<Long> messageCountList = new ArrayList<Long>();

		if (threadNum <= 0) {
			System.out.println("Required to input threadNum(>0)");
			return;
		}
		
		for(int i = 0; i < threadNum;  i++) {
			
			try {
				outputFile = new BufferedReader(new FileReader("C://Users/Administrator/eclipse-workspace/JavaPreprocessing/out-consumer-thread-"+ i + ".txt"));
			} catch (FileNotFoundException e1) {
				System.out.println("Cannot open the file");
				// TODO Auto-generated catch block
				//e1.printStackTrace();
			} 
			
			String line = "";
			while((line = outputFile.readLine()) != null) {
				lineArray = line.split(", ");
				timeList.add(Long.parseLong(lineArray[1]));		
			}
			
			messageCountList.add(Long.parseLong(lineArray[0]));
		}

		long minTime = Collections.min(timeList);
		long maxTime = Collections.max(timeList);
		long totalMessageCount = 0;
		for(int j = 0; j < threadNum; j++) totalMessageCount += messageCountList.get(j);
		
		double msec2sec = (double) (maxTime - minTime)/1000;
		double perSecond = (double) totalMessageCount/msec2sec;
			
		System.out.println("> Processing Time = "+ msec2sec + "(sec) \r\n> Message Count: "+ totalMessageCount);

		DecimalFormat form = new DecimalFormat("#.###");
		System.out.println("> TPS (msg/sec) = "+ form.format(perSecond));
	}
}