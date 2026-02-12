package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

const (
	TaskTypeMap = iota
	TaskTypeReduce
	TaskTypeWait
	TaskTypeExit
)

type RequestTaskArgs struct {
	WorkerId int
}

type RequestTaskReply struct {
	TaskType int
	TaskId   int
	File     string
	NReduce  int
	NMap     int
}

type ReportTaskArgs struct {
	TaskType int
	TaskId   int
	Ok       bool
}

type ReportTaskReply struct{}
