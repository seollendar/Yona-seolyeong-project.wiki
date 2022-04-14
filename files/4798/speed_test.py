
import signal
import time
import socket
import random
import threading
import sys
import os
import argparse
from datetime import datetime
from os import system, name
import requests
from influxdb import InfluxDBClient

parser = argparse.ArgumentParser(description='TCP/UDP tps monitoring test')
parser.add_argument('-s',help='create server TCP : -s (T) / UDP : -s U (default : TCP)', action='store_true')
parser.add_argument('-c' ,help='client dest ip' , action='store', default = None)
parser.add_argument('-p' , type=int , default = 8000 )
parser.add_argument('-u' , action='store_true')
parser.add_argument('-show', help = 'tps print term (sec) (default 1)' , type = int , default = 1)
parser.add_argument('-t' , help = "time to run (default 10s)", type = int ,default = 10)
parser.add_argument('-th' , help = "number of thread (default 1)" , type = int ,default=1)
parser.add_argument('-d', help = "한 커넥션 당 전송할 데이터 양 (Kbyte) (deafult 1)" , type = int ,default = 1)
parser.add_argument('-qos', help = "if you have qos control server, this program report it's bps to qos control server like localhost:port", action='store_true')
args = parser.parse_args()
# print(args.s)
# print(args.c)

bufferSize = 9000
# for linux
# ip = (socket.gethostbyname(socket.getfqdn()))
#for window
ip = socket.gethostbyname(socket.gethostname())
## For INFLUXDB
client = InfluxDBClient('localhost', 8086, 'root', 'keti123', 'network') # host , port , username, password, database
def make_json_body(bps) : 
    json_body =[
    {
        "measurement": "bps",
        "tags":{
            "server_id": "TCPserver1"
        },
        "fields": {
            "value" : bps,
            'input_time' : '%s' % datetime.strftime(datetime.now(), "%Y-%m-%d %H:%M:%S")
        },
        # 'input_time' : '{%s}' % datetime.strftime(datetime.now(), "%Y-%m-%d %H:%M:%S")
    }
    ]
    return json_body


bpsHistory = [1000,1000,1000]

def switchCurrentBps(currentBps):
    for i in range(0,2):
        bpsHistory[i] = bpsHistory[i+1]
    bpsHistory[2] = currentBps
#server
if args.s == True : 
    #TCP
    if args.u == False :

        if args.qos == True:
            # qosServerPort = input("input your qos server port number : ")
            qosServerPort = 3000
            targetBPS = (float)(input("input your target BPS : "))
            TCPServerSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            TCPServerSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)


            TCPServerSocket.bind((ip, args.p))
            TCPServerSocket.listen()
            print("TCP server up and listening at ", ip , ':',args.p)
            TCPClientSocket, addr = TCPServerSocket.accept()
            print('Connected by', addr)

            # response = requests.post(f'http://127.0.0.1:3000/start')
            flag = False
            startTime = datetime.now()
            dataSize = 0
        
            
            while True :
                data = TCPClientSocket.recv(bufferSize)
                dataSize += len(data)
                if not data :
                    break
                if((datetime.now() - startTime).seconds >= args.show ) :
                    tps = (dataSize / args.show)/1024/1024
                    endTime = datetime.now()
                    timespan = '%d.%d' % ((endTime-startTime).seconds , (endTime-startTime).microseconds)
                    bps = tps*8
                    # switchCurrentBps(bps)
                    print('[',endTime.strftime('%I:%M:%S'),'(%.2f)] dataSize : %d Mbytes  |  tps : %d Mbytes/sec (%d Mbps)' %(float(timespan),dataSize/1024/1024, tps, bps))
                    influx_result = client.write_points(make_json_body(tps/1024/1024)) # write data to influxdb # when success return true
                    print("influx write point : " , influx_result)
                    # bps 계속 보내다가 target 보다 낮아지는 시점부터 qosSetting start 
                    response = requests.post(f'http://127.0.0.1:{qosServerPort}', data = {'times' : endTime.strftime('%I:%M:%S'), 'bps' : bps})
                    if(bps < targetBPS and flag == False):
                        if(bpsHistory[0] < targetBPS and bpsHistory[1] < targetBPS) :
                            response = requests.post(f'http://127.0.0.1:3000/start')
                            flag = True
                    
                    # if(flag == True) : 
                    #     response = requests.post(f'http://127.0.0.1:{qosServerPort}', data = {'times' : endTime.strftime('%I:%M:%S'), 'bps' : bps})
                    # QoSSetting 서버를 사용한다고 체크했기 때문에
                    # 서버는 10초에 한번씩 자신의 bps를 QoSSetting 서버에 보내줘야 함
                    
                    
                    startTime = datetime.now()
                    dataSize = 0

        else :
            TCPServerSocket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            TCPServerSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)


            TCPServerSocket.bind((ip, args.p))
            TCPServerSocket.listen()
            print("TCP server up and listening at ", ip , ':',args.p)
            TCPClientSocket, addr = TCPServerSocket.accept()
            print('Connected by', addr)

            startTime = datetime.now()
            dataSize = 0

            while True :
                data = TCPClientSocket.recv(bufferSize)
                dataSize += len(data)
                if not data :
                    break
                if((datetime.now() - startTime).seconds >= args.show ) :
                    tps = dataSize / args.show
                    endTime = datetime.now()
                    timespan = '%d.%d' % ((endTime-startTime).seconds , (endTime-startTime).microseconds)
                    print('[',endTime.strftime('%I:%M:%S'),'(%.2f)] dataSize : %d Mbytes  |  tps : %d Mbytes/sec (%d Mbps)' %(float(timespan),dataSize/1024/1024, tps/1024/1024 , tps/1024/1024*8))
                    influx_result = client.write_points(make_json_body(tps/1024/1024)) # write data to influxdb # when success return true
                    print("influx write point : " , influx_result)
                    startTime = datetime.now()
                    dataSize = 0
                # TCPClientSocket.sendall(data)

        TCPClientSocket.close()
        TCPServerSocket.close()
    #UDP
    else :
        UDPServerSocket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        UDPServerSocket.bind((ip, args.p))
        print("UDP server up and listening at ", ip , ':',args.p)

        startTime = datetime.now()
        dataSize = 0

        while True :
            data = UDPServerSocket.recv(bufferSize)
            dataSize += len(data)
            # print('Client IP: ',ip,'Message Length: ',len(data))
            if((datetime.now() - startTime).seconds >= args.show ) :
                tps = dataSize / args.show
                endTime = datetime.now()
                timespan = '%d.%d' % ((endTime-startTime).seconds , (endTime-startTime).microseconds)
                print('[',endTime.strftime('%I:%M:%S'),'(%.2f)] dataSize : %d Mbytes  |  tps : %d Mbytes/sec (%d Mbps)' %(float(timespan),dataSize/1024/1024, tps/1024/1024 , tps/1024/1024*8))
                startTime = datetime.now()
                dataSize = 0
            # UDPServerSocket.sendto(data, (ip,8000))
else :
    if args.c != None :

        def UDPClient() :
            data = random._urandom(bufferSize) # 1 KB
            # i = random.choice(("[*]","[!]","[#]"))
            startTime = datetime.now()
            dataSize = 0
            count = 1

            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            addr = (str(args.c), int(args.p))

            while True :
                try :
                    s.sendto(data, addr)
                    dataSize += len(data)
                    # print(i + "Packet Sent!!!")
                    if((datetime.now() - startTime).seconds >= args.show ) :
                        if(count == args.t) : 
                            break
                        tps = dataSize / args.show
                        endTime = datetime.now()
                        timespan = '%d.%d' % ((endTime-startTime).seconds , (endTime-startTime).microseconds)
                        print('[',endTime.strftime('%I:%M:%S'),'(%.2f)] dataSize : %d Mbytes  |  tps : %d Mbytes/sec (%d Mbps)' %(float(timespan),dataSize/1024/1024, tps/1024/1024 , tps/1024/1024*8))
                        count += 1
                        startTime = datetime.now()
                        dataSize = 0
                except:
                    s.close()
                    print("[!] Error!!!")
                    

        def TCPClient():
            data = random._urandom(bufferSize)
            i = random.choice(("[*]","[!]","[#]"))
            startTime = datetime.now()
            dataSize = 0
            count = 1
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM) #And here it's using the TCP method as you can see in SOCK_STREAM
            s.connect((args.c,args.p))
            while True:
                try:
                    s.send(data)
                    dataSize += len(data)

                    if((datetime.now() - startTime).seconds >= args.show ) :
                        if(count == args.t) : 
                            break
                        tps = dataSize / args.show
                        endTime = datetime.now()
                        timespan = '%d.%d' % ((endTime-startTime).seconds , (endTime-startTime).microseconds)
                        print('[',endTime.strftime('%I:%M:%S'),'(%.2f)] dataSize : %d Mbytes  |  tps : %d Mbytes/sec (%d Mbps)' %(float(timespan),dataSize/1024/1024, tps/1024/1024 , tps/1024/1024*8))
                        count += 1
                        startTime = datetime.now()
                        dataSize = 0
                except:
                    s.close()
                    print("[*] Error" , sys.exc_info()[0])
                    sys.exit()
        # UDPClient()
        for y in range(args.th):
            if args.u == True:
                # th = threading.Thread(target = UDPClient)
                # th.start()
                UDPClient()
            else:
                # th = threading.Thread(target = TCPClient)
                # th.start()
                TCPClient()

def whereuwere():
    print("Aww man, I'm so sorry, but I can't remember if u were in TCP or UDP")
    print("Put 1 for UDP and 2 for TCP")
    whereman = str(input(" 1 or 2 >:("))
    if whereman == '1':
        UDPClient()
    else:
        TCPClient()

def clear():
	# for windows
    if name == 'nt':
        _ = system('cls')

    # for mac and linux(here, os.name is 'posix')
    else:
        _ = system('clear')

def byebye():
	clear()
	os.system("figlet Youre Leaving Sir -f slant")
	sys.exit(130)

def exit_gracefully(signum, frame):
    # restore the original signal handler as otherwise evil things will happen
    # in raw_input when CTRL+C is pressed, and our signal handler is not re-entrant
    signal.signal(signal.SIGINT, original_sigint)

    try:
        exitc = str(input(" You wanna exit bby <3 ?:"))
        if exitc == 'y':

            byebye()

    except KeyboardInterrupt:
        print("Ok ok, quitting")
        byebye()

    # restore the exit gracefully handler here
    signal.signal(signal.SIGINT, exit_gracefully)

if __name__ == '__main__':
    # store the original SIGINT handler
    original_sigint = signal.getsignal(signal.SIGINT)
    signal.signal(signal.SIGINT, exit_gracefully)

