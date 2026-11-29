import socket 
import threading


def handle_connection(connection):
   
    while True:
        data = connection.recv(1024)
        if not data:
            break
        connection.sendall(b"+PONG\r\n")
    connection.close()


def main():
   
    print("Logs from your program will appear here!")

   
    server_socket = socket.create_server(("localhost", 6379), reuse_port=True)

    while True : 
        connection , client_address = server_socket.accept() 
     
        thread = threading.Thread(target=handle_connection , args=(connection,))
        thread.start()
    
    


if __name__ == "__main__":
    main()
