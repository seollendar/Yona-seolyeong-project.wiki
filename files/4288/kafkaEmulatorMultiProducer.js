const kafka = require('kafka-node')
const moment = require('moment-timezone'); 
moment.tz.setDefault("UTC"); 
const cluster = require('cluster')

var partitionNum;

const numCPUs = require('os').cpus().length;
const threadNum = 5;

var topic = 'webTest';// Topic Name
const ITER_COUNT = 10; // Iteration Count
const SEND_COUNT = 20000; // the number of messages in a producer

function KafkaProduce() {
  const Producer = kafka.Producer,
  client = new kafka.KafkaClient({ kafkaHost: "192.168.77.20:9092", requestTimeout: 600000 }),
  producer = new Producer(client);

  producer.on('ready', function () {
    for (let k = 0; k < SEND_COUNT; k++) {
      if( k % 5 == 0) {
        partitionNum = 0
      } else if ( k % 5 == 1){
        partitionNum = 1
      } else if ( k % 5 == 2){
        partitionNum = 2
      } else if ( k % 5 == 3){
        partitionNum = 3
      } else {
        partitionNum = 4
      }
      
      let ntelsData = {
                    "m2m:sgn": {
                     "nev": {
                       "rep": {
                       "m2m:cin": {
                          "ty": 4,
                          "ri": "cin00S02f9ecfd6-35ef-451e-8672-09ab3ec09a141603350091457",
                          "rn": "cin-S02f9ecfd6-35ef-451e-8672-09ab3ec09a141603350091457",
                          "pi": "cnt00000000000001951",
                          "ct": "20201022T160131",
                          "lt": "20201022T160131",
                          "et": "20201121T160131",
                          "st": 903335,
                          "cr": "SS01228427453",
                          "cnf": "application/json",
                          "cs": 155,
                          "con": {
                           "i": k,  
                          //  "latitude": 37.411360 + (i*0.0001),
                          //  "longitude": 127.129459 + (i*0.0001),
                           "latitude": 37.411360,
                           "longitude": 127.129459,
                           "altitude": 12.934,
                           "velocity": k,
                           "direction": 0,
                           "time": moment().format('YYYY-MM-DDTHH:mm:ss.SSS'),
                           "position_fix": 1,
                           "satelites": 0,
                           "state": "ON"
                          }
                        }
                       },
                       "om": {
                       "op": 1,
                       "org": "SS01228427453"
                        }
                      },
                     "vrq": false,
                     "sud": false,
                     "sur": `/~/CB00061/smartharbor/Device${k}/scnt-location/sub-S01228427453_user`,
                     //"sur": "/~/CB00061/smartharbor/dt1/scnt-location/sub-S01228427453_user",
                     "cr": "SS01228427453"
                    }
                  } 

      var fullBody = JSON.stringify(ntelsData);
      //console.log("fullBody: ", typeof(fullBody), fullBody)
      let payloads = [{ topic: topic, messages: fullBody, partition: partitionNum }];

      producer.send(payloads, function (err, data) {
         if(err) {
          console.log('[kafka-producer]' + err);
        } else {
          console.log(data);
        }

      })
      
    }
  });
  producer.on('error', function (err) {
    console.log("[kafka-prodcuer] Connection Error" + err);
  })

}

// const kafkaprod = async() => {
//   for(let j = 0; j < ITER_COUNT; j++) {
//     KafkaProduce();
//     await sleep(10);
//   }  
// }

// const sleep = (ms) => {
//   return new Promise(resolve=>{
//       setTimeout(resolve,ms)
//   })
// }

function Emulator() {
  if (cluster.isMaster) {
    for (let i = 0; i < threadNum; i++) {
      cluster.fork();
    }

    cluster.on('death', function(worker) {
      console.log('worker' + worker.pid  + ' died --> start again');
      cluster.fork();
    });
  } else {
    //kafkaprod();
    for(let j = 0; j < ITER_COUNT; j++) {
      KafkaProduce();
    }
  }
}

Emulator();
