const express = require('express');
const app = express();

/*
 * config setting
*/
const topic = 'notifi'; 
const partitionSet = 5;
const kafkaHostAddress = "localhost:9092"; 

const port = 7980;
app.listen(port, () => console.log(`Example app listening at http://localhost:${port}`));

const kafka = require('kafka-node')
const Producer = kafka.Producer,
	client = new kafka.KafkaClient({ kafkaHost: kafkaHostAddress }),
	producer = new Producer(client);

producer.on('ready', function () {
    console.log('Producer is on ready');
});

var fullBody, jsonbody, resources, ae, partitionNum, payloads;

// ================================================================

app.post('/noti_for_fastdata', function(req, res){

	fullBody = '';
	req.on('data', function(chunk) {
		fullBody += chunk; 
	});

	req.on('end', function(){
		console.log("fullBody: ", fullBody); //string
		jsonbody = JSON.parse(fullBody);
		resources = jsonbody['m2m:sgn'].sur.split('/');
        ae = resources[4];
		partitionNum = ae.charCodeAt(ae.length-1)%partitionSet;
		
		payloads = [{ topic: topic, messages: fullBody, partition: partitionNum }];
			
		producer.send(payloads, function (err, data) {
			if (err) console.log(err);
			else console.log(data);
		});
					
		res.status(200).send('Received Data');		
		
		producer.on('error', function (err) {
			console.log('error', err)
		});
		
	});
	
});


