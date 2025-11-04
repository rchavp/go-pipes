// package pipes
package main

import (
	"errors"
	"fmt"
	"log"
	"reflect"
	"runtime"
	"strconv"
	"time"
)

func getFnName[I any, O any](fn func(I) (O, error)) string {
	fnName := runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
	defer func() {
		if r := recover(); r != nil {
			fnName = "<UNKNOWN>"
		}
	}()
	return fnName
}

var LOG_LEVEL = 3 // 0=None / 1=Error / 2=Error-Warning / 3=Error-Warning-Debug

func E(msg ...any) {
	if LOG_LEVEL >= 1 {
		log.Println(msg...)
	}
}

func W(msg ...any) {
	if LOG_LEVEL >= 2 {
		log.Println(msg...)
	}
}

func D(msg ...any) {
	if LOG_LEVEL >= 3 {
		log.Println(msg...)
	}
}

func LG(msg ...any) {
	log.Println(msg...)
}

var NUM_CHANS_PER_SUPERVISOR = 10

// type PipeSource[T any] = <-chan Res[T]

type AnyVal = any
type Unknown = any
type SourceType = int

const (
	TGenerator SourceType = iota
	TMap
	TFilter
	TReduce
	TFold
	TSupervisor
)

// type PipeType[I AnyVal, O AnyVal] interface {
// 	PipeSink[I] | PipeSource[I, O]
// }

type ChanOfRes[T AnyVal] = <-chan Res[T]

type PipeSource[T AnyVal] struct {
	Id       int64
	Type     SourceType
	Ch       ChanOfRes[T]
	Aliases  *[]chan Res[T]
	AllowMux bool
	AliasIdx int
}

type Supervisor[T AnyVal] struct {
	Id   int64
	Type SourceType
}

type PipeSink[T AnyVal] = chan<- T
type PipeGeneratorFn[T AnyVal] = func(PipeSink[T])
type MapFn[I AnyVal, O AnyVal] = func(I) (O, error)

// This is the data type we pass around in the channels, an Either monad
type Res[T AnyVal] struct {
	Id  int64
	Val T
	Err error
}

var supervisorId int64 = 0
var sourceId int64 = 0
var txfmId int64 = 1
var resId int64 = 1

func MakeSource[N any](fn func(chan<- N)) (*PipeSource[N], func()) {
	ch := make(chan Res[N])
	sparkCh := make(chan bool)
	sparkFn := func() {
		sparkCh <- true
	}
	go func() {
		<-sparkCh // Pause until the spark signal is sent
		close(sparkCh)
		chInner := make(chan N)
		defer close(ch)
		go func() {
			defer close(chInner)
			fn(chInner)
		}()
		for out := range chInner {
			D("Generating val ->", out)
			ch <- Res[N]{Val: out, Err: nil}
		}
	}()
	sourceId++
	return &PipeSource[N]{Id: sourceId, Type: TGenerator, Ch: ch}, sparkFn
}

func MakeSupervisor[O AnyVal](inPipe *PipeSource[O]) *Supervisor[O] {
	supervisorId++
	name := "Supervisor_" + strconv.FormatInt(supervisorId, 10)
	outCh := make(chan Res[O], NUM_CHANS_PER_SUPERVISOR)
	func() {
		// defer close(outCh)
		for in := range inPipe.Ch {
			D(name, "took", in.Val, "and returned", in.Val)
			outCh <- in
		}
	}()
	return &Supervisor[O]{Id: supervisorId, Type: TSupervisor}
}

func spawn[I, O AnyVal](outCh chan Res[O], name string, fn MapFn[I, O], allowMux bool, in Res[I] ) {
	var res Res[O]
	err := in.Err
	if err == nil {
		out, err := (func() (out O, err error) {
			fnName := getFnName(fn)
			defer func() {
				if r := recover(); r != nil {
					switch x := r.(type) {
					case string, error:
						err = fmt.Errorf("Function \"%s\" panicked -> %s", fnName, x)
					default:
						err = errors.New("unknown panic")
					}
					r = nil
				}
			}()
			out, err = fn(in.Val)
			return
		})()
		if err == nil {
			D(name, "took", in.Val, "and returned", out, ". Output Pipe AllowMux ->", allowMux)
			res = Res[O]{Val: out, Err: nil}
		} else {
			res = Res[O]{Err: err}
		}
	} else {
		res = Res[O]{Err: err}
	}
	res.Id = resId
	resId++
	outCh <- res
}

func MakeMap[I, O any](fn func(I) (O, error), allowMux bool, inPipe *PipeSource[I]) *PipeSource[O] {
	name := "PipeSource_" + strconv.FormatInt(txfmId, 10)
	outCh := make(chan Res[O])
	pipePlain := PipeSource[O]{Id: 1, Type: TMap, Ch: outCh}
	inPipe.AllowMux = allowMux

	aliases := make([]chan Res[O], NUM_CHANS_PER_SUPERVISOR)
	aliasIdx := 0
	aliases[aliasIdx] = outCh

	go func() {
		defer close(outCh)
		for in := range inPipe.Ch {
			spawn(outCh, name, fn, allowMux, in)
		}
	}()
	return &pipePlain
}

func main() {

	LOG_LEVEL = 4

	out, start := Pipe2(
		func(sink chan<- int) {
			// vals := []int{1, 2}
			vals := make([]int, 2)
			for i := range vals {
				vals[i] = i + 1
			}
			for _, v := range vals {
				// D("Source is yielding ->", v)
				sink <- v // Yield data
			}
		},
		func(v int) (int, error) {
			if v == 2 {
				return 1 / (v - 2), nil
			}
			time.Sleep(2 * time.Second)
			return v * 10, nil
		},
		// func(v int) (string, error) {
		// 	return "ZZ-" + strconv.Itoa(v), nil
		// },
	)
	start()
	// time.Sleep(5 * time.Second)
	c := 1
	for res := range out.Ch {
		log.Print("Res #", c, " -> ", res)
		c++
		// if res.Err == nil {
		// 	log.Print("Txfm result ::::", res.Val)
		// } else {
		// 	log.Print("ERROR!!!! -> ", res.Err)
		// }
	}

	log.Print("DONE ..........")
}

///////////////////////////////////////////////////////////
//                   PIPE FUNCTIONS
///////////////////////////////////////////////////////////

func Pipe2[T1, T2 AnyVal](
	fn1 PipeGeneratorFn[T1],
	fn2 MapFn[T1, T2],
) (*PipeSource[T2], func()) {
	mp1, start := MakeSource(fn1)
	// sup1 := MakeSupervisor[T1, T2](mp1)
	mp2 := MakeMap(fn2, true, mp1)
	return mp2, start
}
