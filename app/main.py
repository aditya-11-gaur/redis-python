import socket 
import asyncio


async def handle_connection(reader , writer):

   
    try :
        while True:
            data = await reader.readline(1024)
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
    server = await asyncio.start_server(handle_connection, "localhost" , 6379 , reuse_port=True)

    async with server:
        await server.serve_forever()
    
    


if __name__ == "__main__":
    asyncio.run(main())
