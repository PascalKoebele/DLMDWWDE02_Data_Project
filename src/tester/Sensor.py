import random as rn
import time
import socket
import sys

def main():
    # Create a TCP/IP socket
    filename = "./TCP_conn.txt"
    with open(filename, "r") as f:
        try:
            ip = f.readline().strip()
            port = int(f.readline())
        except:
            print("data could not be read")
            
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    
    # Connect the socket to the port where the server is listening
    server_address = (ip, port)
    print(sys.stderr, 'connecting to %s port %s' % server_address)
    sock.connect(server_address)
    while(True):
        temperature = rn.randrange(20,30)
        try:
                
            message = f'{temperature}'
            print(sys.stderr, 'sending "%s"' % message)
            sock.sendall(message.encode('utf-8'))

        except:
            print(sys.stderr, 'closing socket')
            sock.close()
            break


        time.sleep(1)

if __name__ == "__main__":
    main()