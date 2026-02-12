package mr

import (
	"log"
	"sync"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

type TaskState int

const (
	TaskIdle TaskState = iota
	TaskInProgress
	TaskDone
)

type TaskMeta struct {
	State     TaskState
	StartTime time.Time
}

type Coordinator struct {
	files   []string
	nReduce int

	mapTasks    []TaskMeta
	reduceTasks []TaskMeta

	mapDone    int
	reduceDone int

	mu sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reduceDone == len(c.reduceTasks)
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := &Coordinator{
		files:       files,
		nReduce:     nReduce,
		mapTasks:    make([]TaskMeta, len(files)),
		reduceTasks: make([]TaskMeta, nReduce),
	}
	c.server(sockname)
	return c
}

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	*reply = RequestTaskReply{}

	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	timeout := 10 * time.Second

	if c.mapDone < len(c.mapTasks) {
		for mapId, task := range c.mapTasks {
			if task.State == TaskIdle || (task.State == TaskInProgress && now.Sub(task.StartTime) > timeout) {
				c.mapTasks[mapId].State = TaskInProgress
				c.mapTasks[mapId].StartTime = now

				reply.TaskType = TaskTypeMap
				reply.TaskId = mapId
				reply.File = c.files[mapId]
				reply.NReduce = c.nReduce
				reply.NMap = len(c.mapTasks)
				return nil
			}
		}
		reply.TaskType = TaskTypeWait
		return nil
	}

	if c.reduceDone < len(c.reduceTasks) {
		for reduceId, task := range c.reduceTasks {
			if task.State == TaskIdle || (task.State == TaskInProgress && now.Sub(task.StartTime) > timeout) {
				c.reduceTasks[reduceId].State = TaskInProgress
				c.reduceTasks[reduceId].StartTime = now

				reply.TaskType = TaskTypeReduce
				reply.TaskId = reduceId
				reply.File = ""
				reply.NReduce = c.nReduce
				reply.NMap = len(c.mapTasks)
				return nil
			}
		}
		reply.TaskType = TaskTypeWait
		return nil
	}

	reply.TaskType = TaskTypeExit
	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !args.Ok {
		// Можно игнорировать: задача уйдёт по таймауту на пере-выдачу.
		return nil
	}

	switch args.TaskType {
	case TaskTypeMap:
		id := args.TaskId
		if id >= 0 && id < len(c.mapTasks) && c.mapTasks[id].State != TaskDone {
			c.mapTasks[id].State = TaskDone
			c.mapDone++
		}
	case TaskTypeReduce:
		id := args.TaskId
		if id >= 0 && id < len(c.reduceTasks) && c.reduceTasks[id].State != TaskDone {
			c.reduceTasks[id].State = TaskDone
			c.reduceDone++
		}
	}
	return nil
}
