import socket 
import threading


def worker(connection , client_address , conn_id):
   
    while True:
        data = connection.recv(1024)
        if not data:
            break
        connection.sendall(b"+PONG\r\n")


def main():
   
    print("Logs from your program will appear here!")

   
    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)
    connection_cnt = 0
    threads=[]
    while True : 
        connection , client_address = server_socket.accept() # wait for client
        connection_cnt+=1
        thread = threading.Thread(target=worker , args=(connection,client_address ,"connection-{connection_cnt}" ))
        thread.start()
        threads.append(thread)
    


if __name__ == "__main__":
    main()
