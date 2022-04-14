package keti.seolzero.timeMeter;

import java.awt.List;


import java.io.File;
import java.io.FileNotFoundException;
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
		int threadNum = 3;
		BufferedReader outputFile = null;
		String[] lineArray = null;
		ArrayList<String> timeList = new ArrayList<String>();
		double msec2sec, perSecond;


		for(int i = 0; i<threadNum;  i++) {
			outputFile = new BufferedReader(new FileReader("C://eclipsework//output/out-consumer-thread-" + i + ".txt"));


			String line = "";
			while((line = outputFile.readLine()) != null){
				lineArray = line.split(" ");

				timeList.add(lineArray[0]);		
			}


		}
		System.out.println("timeList: "+timeList);
		String minTime = Collections.min(timeList);
		String maxTime = Collections.max(timeList);
		Long Long_min = Long.parseLong(minTime);
		Long Long_max = Long.parseLong(maxTime);
		System.out.println("> process-Time = "+ (Long_max-Long_min) + "\r\n> count: "+ lineArray[2]);


		msec2sec = (double) (Long_max-Long_min)/1000;
		perSecond = (double) Long.parseLong(lineArray[2])/msec2sec;

		DecimalFormat form = new DecimalFormat("#.###");
		System.out.println("> count/process-Time = "+ form.format(perSecond));

	}
}