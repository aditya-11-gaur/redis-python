import socket 
import asyncio


async def handle_connection(reader , writer):

    while True:
        try :
            data = await reader.read(1024)
            if not data:
                break
            writer.write(b"+PONG\r\n")
            await writer.drain()
        except (ConnectionResetError , BrokenPipeError) :
            pass
        finally:
            writer.close()
            await writer.wait_closed()


async def main():

    loop = asyncio.get_running_loop()
   
    print("Logs from your program will appear here!")
    server = asyncio.start_server(handle_connection, "localhost" , 6379 , reuse_port=True)
    
    


if __name__ == "__main__":
    asyncio.run(main())
