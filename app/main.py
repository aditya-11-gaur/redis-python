import socket 
import asyncio
import io
import time
from collections import deque
from itertools import islice
from bisect import bisect_left, bisect_right
import heapq
from itertools import count


waiter_seq = count() # for heap 
client_seq = count()
store = {}
list_store={}
stream_store={}
blocked_clients = {}
blocked_stream_clients = {}

watching_clients = {}
client_dirty_flag = {}


async def handle_blocked_clients(list_key):
      if list_key in blocked_clients :
        waiters = blocked_clients[list_key]
        while waiters and list_store[list_key]:
            future = waiters.popleft()
            if not future.done():
                future.set_result(list_store[list_key].popleft())

async def handle_stream_blocked_clients(stream_key ,curr_id , idx):
      if stream_key in blocked_stream_clients :
        waiters_heap = blocked_stream_clients[stream_key]
        while waiters_heap and waiters_heap[0][0] < curr_id :
            future = waiters_heap[0][2]
            heapq.heappop(waiters_heap)
            if not future.done():
                future.set_result([stream_store[stream_key][idx]])

async def xread_response(stream_key , resp_stream , writer):
    writer.write(b"*2\r\n")
    writer.write(f"${len(stream_key)}\r\n{stream_key}\r\n".encode())
    writer.write(f"*{len(resp_stream)}\r\n".encode())
    for stream_item in resp_stream:
        writer.write(b"*2\r\n")
        item_id = str(stream_item[0][0]) + "-" + str(stream_item[0][1])
        writer.write(f"${len(item_id)}\r\n{item_id}\r\n".encode())
        dict = stream_item[1]
        writer.write(f"*{len(dict)*2}\r\n".encode())
        for key in dict:
            writer.write(f"${len(key)}\r\n{key}\r\n${len(dict[key])}\r\n{dict[key]}\r\n".encode())

def parse_xrange_id(raw_id , is_end=False):

    if raw_id == "-":
        return (0,0)
    elif raw_id == "+":
        return (float("inf") , float("inf"))
    elif "-"  in raw_id :
        return (int(raw_id.split("-")[0]) , int(raw_id.split("-")[1]))  
    else :
        return (int(raw_id) ,  float("inf") if is_end else 0 )

def write_array(writer, arr):
    writer.write(f"*{len(arr)}\r\n".encode())
    for val in arr:
        if isinstance(val, str):
            encoded = val.encode()
            writer.write(f"${len(encoded)}\r\n".encode() + encoded + b"\r\n")
        elif isinstance(val, bytes):
            writer.write(val)
        elif isinstance(val, int):
            writer.write(f":{val}\r\n".encode())
        elif val is None:
            writer.write(b"$-1\r\n")
        elif isinstance(val, (list, tuple)):
            write_array(writer, val)
        else:
            raise TypeError(f"Unsupported RESP type: {type(val)}")


def mark_dirty(key):
    for client_id in watching_clients.get(key , ()):
        client_dirty_flag[client_id] = 1

async def implement_command( writer , elements) : 


    if elements[0] == "PING":
        writer.write(b"+PONG\r\n")
    elif elements[0] == "ECHO" :
        msg= elements[1]
        response = f"${len(msg)}\r\n{msg}\r\n".encode()
        writer.write(response)
    elif elements[0] == "SET":
        key = elements[1]
        value = elements[2]
        expiry = -1
        if len(elements) > 3 : 
            expiry = int(elements[4]) + int(time.time()*1000)
        store[key] = [value , expiry]
        mark_dirty(key)
        writer.write(b"+OK\r\n")
    elif elements[0] == "GET":
        key= elements[1]
        if key not in store:
            writer.write(b"$-1\r\n")
        else :
            value = store[key][0]
            expiry = store[key][1]
            if (expiry >=  int(time.time()*1000)) or (expiry == -1):
                response = f"${len(value)}\r\n{value}\r\n".encode()
                writer.write(response)
            else : 
                writer.write(b"$-1\r\n") 
    elif elements[0] == "RPUSH":
        list_key= elements[1]
        new_elements = elements[2 :]

        if list_key not in list_store:
            list_store[list_key] = deque()
        
        
        list_store[list_key].extend(new_elements)
        response = f":{len(list_store[list_key])}\r\n".encode()
        writer.write(response)

        await handle_blocked_clients(list_key)

    elif elements[0] == "LRANGE":
        list_key = elements[1]
        start = int(elements[2])
        end = int(elements[3])
        
        empty_response = b"*0\r\n"
        if list_key not in list_store : 
            writer.write(empty_response)
        else :
            deq = list_store[list_key]
            if start < 0 :
                start = len(deq) + start
            if end < 0 : 
                end = len(deq) + end
            start = max(0 ,start)
            end = min(end ,len(deq) - 1)

            if start < len(deq) and end >= 0 and start <= end:
                writer.write(f"*{end-start+1}\r\n".encode())
                result = list(islice(deq , start , end+1))
                for item in result:
                    writer.write(f"${len(item)}\r\n".encode())
                    writer.write(f"{item}\r\n".encode()) #fix requred 
            else : 
                writer.write(empty_response)


    elif elements[0] == "LPUSH":    
        list_key = elements[1]
        if list_key not in list_store:
            list_store[list_key] = deque()
        deq = list_store[list_key]
        new_elements = elements[2 : ]
        deq.extendleft(new_elements)

        # ideally we should use deque here as that is o(1) in both ends and o(n) in middle lookups
        # and middle lookups are rare in redis 
        # the best thing to use is to make chunks out of the list and each chunk is a deque
        # that keeps append prepend o(1) and middle parts as o(root n) => Square root decomposition.

        response = f":{len(list_store[list_key])}\r\n".encode()
        writer.write(response)

        await handle_blocked_clients(list_key)


    elif elements[0] =="LLEN":
        list_key= elements[1]
        if list_key not in list_store:
            writer.write(b":0\r\n")
        else :
            writer.write(f":{len(list_store[list_key])}\r\n".encode())
    elif elements[0] == "LPOP":
        list_key = elements[1]
        count = 1
        if len(elements) > 2 :
            count = int(elements[2])
            count =min(count , len(list_store[list_key]))
        if list_key not in list_store :
            writer.write(b"$-1\r\n")
        else :
            if count > 1 :
                writer.write(f"*{count}\r\n".encode())
            for i in range(count):
                left_item = list_store[list_key].popleft()
                writer.write(f"${len(left_item)}\r\n{left_item}\r\n".encode())
    elif elements[0] == "BLPOP":
        list_key= elements[1]
        timeout = float(elements[2])
        
        
        if list_key not in list_store or len(list_store[list_key]) < 1 :
            if list_key not in blocked_clients:
                blocked_clients[list_key] = deque()
            future = asyncio.get_running_loop().create_future()
            blocked_clients[list_key].append(future)

            try : 
                if timeout == 0 :
                    item = await future
                else : 
                    item = await asyncio.wait_for(future , timeout=timeout)
                writer.write(f"*2\r\n".encode())
                writer.write(f"${len(list_key)}\r\n{list_key}\r\n${len(item)}\r\n{item}\r\n".encode())

            except asyncio.TimeoutError:
                writer.write(b"*-1\r\n")
            
        else :
            left_item = list_store[list_key].popleft()
            writer.write(f"${len(left_item)}\r\n{left_item}\r\n".encode())
    elif elements[0] == "TYPE":
        key = elements[1]
        if (key in store) and (store[key][1] > time.time()*1000 or store[key][1] == -1):
            writer.write(b"+string\r\n")
        elif key in list_store:
            writer.write(b"+list\r\n")
        elif key in stream_store:
            writer.write(b"+stream\r\n")
        else:
            writer.write(b"+none\r\n")
    elif elements[0] == "XADD":
        stream_key= elements[1]
        if stream_key not in stream_store:
            stream_store[stream_key] = []

        stream = stream_store[stream_key]
        dict = {}

        prev_id_time = 0
        prev_id_seq_num = 0
        
        if len(stream) > 0 : 
            prev_id_time = stream[-1][0][0]
            prev_id_seq_num = stream[-1][0][1]


        id= elements[2]
        if(id == "*"):
            i_time = int(time.time()*1000)
            id = str(i_time) + "-*"
        id_time = int(id.split("-")[0])
        id_seq_num = id.split("-")[1]

        if id_seq_num == "*" :
            id_seq_num = 0
            if int(id_time) == 0 :
                id_seq_num = 1

            if prev_id_time == int(id_time):
                id_seq_num = prev_id_seq_num + 1
        
        else :
            id_seq_num = int(id_seq_num)

        

        id = str(id_time) + "-" + str(id_seq_num)
        
        
    
        if id == "0-0":
            writer.write(b"-ERR The ID specified in XADD must be greater than 0-0\r\n")
        elif prev_id_time < id_time or (prev_id_time == id_time  and prev_id_seq_num < id_seq_num ): 

            for i in range(3,len(elements) , 2):
                kkey = elements[i]
                vval = elements[i+1]
                dict[kkey] =vval
            curr_id = (int(id.split("-")[0]) , int(id.split("-")[1]))
            stream.append( ( curr_id , dict) )
            await handle_stream_blocked_clients(stream_key,curr_id , len(stream)-1)


            writer.write(f"${len(id)}\r\n{id}\r\n".encode())
        else : 
            writer.write(f"-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n".encode())

    elif elements[0] == "XRANGE":
        stream_key = elements[1]
        stream = stream_store.get(stream_key,[])
        start_id = parse_xrange_id(elements[2] , 0)
        end_id =  parse_xrange_id(elements[3] , 1)

        left = bisect_left(stream , start_id , key = lambda item : item[0])
        right = bisect_right(stream , end_id , key = lambda item : item[0])

        writer.write(f"*{max(0, right-left)}\r\n".encode())

        for stream_item in stream[left:right]:
            writer.write(f"*{len(stream_item)}\r\n".encode())
            item_id= str(stream_item[0][0]) + "-" + str(stream_item[0][1])
            writer.write(f"${len(item_id)}\r\n{item_id}\r\n".encode())
            dict = stream_item[1]
            writer.write(f"*{len(dict)*2}\r\n".encode())
            for key in dict :  
                writer.write(f"${len(key)}\r\n{key}\r\n${len(dict[key])}\r\n{dict[key]}\r\n".encode())
    elif elements[0] == "XREAD" and elements[1].upper() == "STREAMS":
        total_streams = (len(elements)- 2 )//2
        stream_keys = elements[2: 2 + total_streams]
        item_ids = elements[2+total_streams : 2+2*total_streams ]

        
        results=[]

        for i in range(total_streams):
            stream_key= stream_keys[i]
            stream = stream_store.get(stream_key,[])
            item_id = parse_xrange_id(item_ids[i] ,is_end=False)
            right = bisect_right(stream , item_id , key = lambda item : item[0])

            if right < len(stream):
                results.append((stream_key, stream[right:]))
                


        if not results:
            writer.write(b"*-1\r\n")
        else : 
            writer.write(f"*{len(results)}\r\n".encode())

            for r in results:
                stream_key = r[0]
                resp_stream = r[1]
                await xread_response(stream_key , resp_stream , writer)
                
    elif elements[0] == "XREAD" and elements[1].upper() == "BLOCK":
        timeout = int(elements[2]) / 1000
        stream_key = elements[4]
        stream = stream_store.get(stream_key , [])
        
        if elements[5] == "$":
            item_id = (0,0)
            if len(stream)>0:
                item_id= stream[-1][0]
        else :  
            item_id = ( int(elements[5].split("-")[0])  , int(elements[5].split("-")[1]))
        
        
        right = bisect_right(stream , item_id , key = lambda item : item[0])


        if(right == len(stream)):
            if stream_key not in blocked_stream_clients:
                blocked_stream_clients[stream_key] = []
            future = asyncio.get_running_loop().create_future()
            heap = blocked_stream_clients[stream_key]
            heapq.heappush(heap , (item_id , next(waiter_seq) ,  future))
            
            try :
                if timeout == 0:
                    resp_stream = await future
                else :
                    resp_stream = await asyncio.wait_for(future , timeout=timeout)
                writer.write(b"*1\r\n")
                await xread_response(stream_key , resp_stream , writer )
            except asyncio.TimeoutError:
                writer.write(b"*-1\r\n")
        else :
            writer.write(b"*1\r\n")
            await xread_response(stream_key , stream[right:] , writer)
    elif elements[0] == "INCR":
        key = elements[1]
        
        raw_val = store.get(key, ["0" , -1])
        try : 
            val = int(raw_val[0])
        except: 
            writer.write(b"-ERR value is not an integer or out of range\r\n")
        else :
            val+=1
            store[key] = [str(val) , raw_val[1]]
            mark_dirty(key)
            writer.write(f":{store[key][0]}\r\n".encode())



async def handle_connection(reader , writer):
    multi_flag = 0
    command_queue = deque()
    client_watched_keys = set()
    client_id= next(client_seq)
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
            allowed_commands_after_multi = ["EXEC" , "DISCARD" , "WATCH"]

            
            if elements[0] == "MULTI":
                multi_flag = 1
                writer.write(b"+OK\r\n")
            elif elements[0] == "EXEC":
                if multi_flag == 0:
                    writer.write(b"-ERR EXEC without MULTI\r\n")
                else :
                    multi_flag =0
                    responses = []
                    dirty_flag_val = client_dirty_flag.get(client_id,0)
                    if dirty_flag_val == 1 :
                        command_queue.clear()
                        writer.write(b"*-1\r\n")
                    else :
                        while len(command_queue) > 0 :
                            command = command_queue.popleft()
                            buf = io.BytesIO()
                            await implement_command(buf,command)
                            responses.append(buf.getvalue())
                        write_array(writer , responses)
                    
                    client_dirty_flag[client_id] = 0
                    for key in client_watched_keys:
                        if key in watching_clients:
                            watching_clients[key].discard[client_id]
                    client_watched_keys.clear()
                    
            elif elements[0] == "DISCARD":
                if multi_flag == 0 :
                    writer.write(b"-ERR DISCARD without MULTI\r\n")
                else :
                    multi_flag =0
                    command_queue.clear()
                    client_dirty_flag[client_id] = 0
                    writer.write(b"+OK\r\n")
            elif elements[0] == "WATCH":
                if multi_flag == 1:
                    writer.write(b"-ERR WATCH inside MULTI is not allowed\r\n")
                else :
                    for key in elements[1 :]:
                        if key not in watching_clients :
                            watching_clients[key] = set()
                        watching_clients[key].add(client_id)
                        client_watched_keys.add(key)
                    writer.write(b"+OK\r\n")
            elif elements[0] == "UNWATCH":
                for key in client_watched_keys:
                    if key not in watching_clients:
                        continue
                    watching_clients[key].discard(client_id)
                client_watched_keys.clear()
                client_dirty_flag[client_id] = 0
                writer.write(b"+OK\r\n")
            elif multi_flag == 1 : 
                    command_queue.append(elements)
                    writer.write(b"+QUEUED\r\n")
            else :
                await implement_command(writer , elements)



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
