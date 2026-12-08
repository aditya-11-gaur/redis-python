import socket 
import asyncio


async def handle_connection(reader , writer):

   
    try :
        while True:
            data = await reader.readline()
            if not data:
                break
            
            num_elements = int(data[1:-2])
            elements = []
            
            for i in range(num_elements) :
                data = await reader.readline()
                num_bytes = int(data[1:-2])
                element = await reader.readexactly(num_bytes + 2)
                elements.append(element[:-2].decode())

            elements[0] = elements[0].upper()

            if elements[0] == "PING":
                writer.write(b"+PONG\r\n")
            elif elements[0] == "ECHO" :
                msg= elements[1]
                response = f"${len(msg)}\r\n{msg}\r\n".encode()
                writer.write(response)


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
