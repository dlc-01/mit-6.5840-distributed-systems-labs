package mr

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)
import "log"
import "net/rpc"
import "hash/fnv"
import "os"

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}
	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue, reducef func(string, []string) string) {
	coordSockName = sockname

	for {
		req := RequestTaskArgs{}
		resp := RequestTaskReply{}

		if ok := call("Coordinator.RequestTask", &req, &resp); !ok {
			return
		}

		switch resp.TaskType {
		case TaskTypeMap:
			err := runMapTask(resp.TaskId, resp.File, resp.NReduce, mapf)
			_ = call("Coordinator.ReportTask", &ReportTaskArgs{TaskType: TaskTypeMap, TaskId: resp.TaskId, Ok: err == nil}, &ReportTaskReply{})

		case TaskTypeReduce:
			err := runReduceTask(resp.TaskId, resp.NMap, reducef)
			_ = call("Coordinator.ReportTask", &ReportTaskArgs{TaskType: TaskTypeReduce, TaskId: resp.TaskId, Ok: err == nil}, &ReportTaskReply{})

		case TaskTypeWait:
			time.Sleep(300 * time.Millisecond)

		case TaskTypeExit:
			return
		}
	}
}

func runMapTask(mapId int, filename string, nReduce int, mapf func(string, string) []KeyValue) error {
	data, err := os.ReadFile(filename)
	if err != nil {
		return err
	}
	kva := mapf(filename, string(data))

	buckets := make([][]KeyValue, nReduce)
	for _, kv := range kva {
		rid := ihash(kv.Key) % nReduce
		buckets[rid] = append(buckets[rid], kv)
	}

	for rid := 0; rid < nReduce; rid++ {
		tmp, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			return err
		}

		enc := json.NewEncoder(tmp)
		for _, kv := range buckets[rid] {
			if err := enc.Encode(&kv); err != nil {
				_ = tmp.Close()
				_ = os.Remove(tmp.Name())
				return err
			}
		}

		if err := tmp.Close(); err != nil {
			_ = os.Remove(tmp.Name())
			return err
		}

		finalName := fmt.Sprintf("mr-%d-%d", mapId, rid)
		if err := os.Rename(tmp.Name(), finalName); err != nil {
			_ = os.Remove(tmp.Name())
			return err
		}
	}

	return nil
}

func runReduceTask(reduceId int, nMap int, reducef func(string, []string) string) error {
	var kva []KeyValue

	for mapId := 0; mapId < nMap; mapId++ {
		name := fmt.Sprintf("mr-%d-%d", mapId, reduceId)
		f, err := os.Open(name)
		if err != nil {
			// если файла нет из-за пере-выдач/гонок, можно вернуть ошибку и дать таймауту переотдать reduce
			return err
		}

		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		_ = f.Close()
	}

	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })

	tmp, err := os.CreateTemp(".", "mr-out-tmp-*")
	if err != nil {
		return err
	}

	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[j].Key == kva[i].Key {
			j++
		}

		key := kva[i].Key
		values := make([]string, 0, j-i)
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}

		out := reducef(key, values)

		fmt.Fprintf(tmp, "%v %v\n", key, out)

		i = j
	}

	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}

	finalName := fmt.Sprintf("mr-out-%d", reduceId)
	if err := os.Rename(tmp.Name(), finalName); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return nil
}
