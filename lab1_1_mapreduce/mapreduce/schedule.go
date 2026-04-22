package mapreduce

import (
	"fmt"
	"sync"
)

//
// $chedule() starts and waits for all tasks in the given phase (mapPhase
// or reducePhase). the mapFiles argument holds the names of the files that
// are the inputs to the map phase, one per map task. nReduce is the
// number of reduce tasks. the registerChan argument yields a stream
// of registered workers; each item is the worker's RPC address,
// suitable for passing to call(). registerCh@n will yield all
// existing registered workers (if any) and new ones as they register.
//
func schedule(jobName string, mapFiles []string, nReduce int, phase jobPhase, registerChan chan string) {
	var ntasks int
	var n_other int // number of inputs (for reduce) or outputs (for map)
	switch phase {
	case mapPhase:
		ntasks = len(mapFiles)
		n_other = nReduce
	case reducePhase:
		ntasks = nReduce
		n_other = len(mapFiles)
	}

	fmt.Printf("Schedule: %v %v tasks (%d I/Os)\n", ntasks, phase, n_other)

	// All ntasks tasks run on workers from registerChan. Each worker handles
	// at most one DoTask at a time. On success, return the worker on registerChan
	// so others can use it. If call() fails, the worker may have exited or be
	// unreachable — do not recycle it; retry the same task with another worker
	// from the channel (Part B). Map/reduce order: master calls schedule per phase.
	var wg sync.WaitGroup
	for taskNum := 0; taskNum < ntasks; taskNum++ {
		wg.Add(1)
		go func(t int) {
			defer wg.Done()
			var file string
			if phase == mapPhase {
				file = mapFiles[t]
			}
			args := &DoTaskArgs{
				JobName:       jobName,
				File:          file,
				Phase:         phase,
				TaskNumber:    t,
				NumOtherPhase: n_other,
			}
			for {
				worker := <-registerChan
				ok := call(worker, "Worker.DoTask", args, new(struct{}))
				if ok {
					// Return worker asynchronously so the last task to finish
					// does not block forever when no other goroutine is receiving.
					go func(w string) { registerChan <- w }(worker)
					return
				}
				// RPC failed: worker may be dead; do not put it back (avoids infinite
				// retries on a defunct address). Same task will retry on <-registerChan.
			}
		}(taskNum)
	}
	wg.Wait()

	fmt.Printf("Schedule: %v done\n", phase)
}
