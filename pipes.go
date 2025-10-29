package pipes

import (
	"errors"
	"fmt"
	"log"
	"reflect"
	"runtime"
	"strconv"
)

type PipeSource[T any] = <-chan Res[T]
type PipeSink[T any] = chan<- T
type PipeSinkFn[T any] = func(PipeSink[T])

// type Arity1Fn[T1 any, T2 any] func(T1) PipeSource[T2]

type Res[T any] struct {
	Id int64
	Val T
	Err error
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

func MakeSource[TChan any](fn PipeSinkFn[TChan]) PipeSource[TChan] {
	ch := make(chan Res[TChan])
	go func() {
		chInner := make(chan TChan)
		defer close(ch)
		go func() {
			defer close(chInner)
			fn(chInner)
		}()
		for out := range chInner {
			D("Generating val ->", out)
			ch <- Res[TChan]{Val: out, Err: nil}
		}
	}()
	return ch
}

var txfmId int64 = 1
var resId int64 = 1

func GetMap[I any, O any](inCh PipeSource[I], fn func(I) (O, error)) PipeSource[O] {
	name := "Txfm_" + strconv.FormatInt(txfmId, 10)
	txfmId++
	outCh := make(chan Res[O])
	go func() {
		defer close(outCh)
		for in := range inCh {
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
					D(name, "took", in.Val, "and returned", out)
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
	}()
	return outCh
}

func getFnName[I any, O any](fn func(I) (O, error)) string {
	fnName := runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
	defer func() {
		if r := recover(); r != nil {
			fnName = "<UNKNOWN>"
		}
	}()
	return fnName
}

func main() {
	LOG_LEVEL = 4

	out := Pipe3(
		func(sink PipeSink[int]) {
			vals := []int{1, 2, 3, 4}
			for _, v := range vals {
				// D("Source is yielding ->", v)
				sink <- v // Yield data
			}
		},
		func(v int) (int, error) {
			if v == 2 {
				return 1 / (v - 2), nil
			}
			return v * 2, nil
		},
		func(v int) (string, error) {
			return "<" + strconv.Itoa(v) + ">", nil
		},
	)

	c := 1
	for res := range out {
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

func Pipe2[T1 any, T2 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
) PipeSource[T2] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	return txfm1
}

func Pipe3[T1 any, T2 any, T3 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
) PipeSource[T3] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	return txfm2
}

func Pipe4[T1 any, T2 any, T3 any, T4 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
) PipeSource[T4] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	return txfm3
}

func Pipe5[T1 any, T2 any, T3 any, T4 any, T5 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
	fn5 func(T4) (T5, error),
) PipeSource[T5] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	txfm4 := GetMap(txfm3, fn5)
	return txfm4
}

func Pipe6[T1 any, T2 any, T3 any, T4 any, T5 any, T6 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
	fn5 func(T4) (T5, error),
	fn6 func(T5) (T6, error),
) PipeSource[T6] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	txfm4 := GetMap(txfm3, fn5)
	txfm5 := GetMap(txfm4, fn6)
	return txfm5
}

func Pipe7[T1 any, T2 any, T3 any, T4 any, T5 any, T6 any, T7 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
	fn5 func(T4) (T5, error),
	fn6 func(T5) (T6, error),
	fn7 func(T6) (T7, error),
) PipeSource[T7] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	txfm4 := GetMap(txfm3, fn5)
	txfm5 := GetMap(txfm4, fn6)
	txfm6 := GetMap(txfm5, fn7)
	return txfm6
}

func Pipe8[T1 any, T2 any, T3 any, T4 any, T5 any, T6 any, T7 any, T8 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
	fn5 func(T4) (T5, error),
	fn6 func(T5) (T6, error),
	fn7 func(T6) (T7, error),
	fn8 func(T7) (T8, error),
) PipeSource[T8] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	txfm4 := GetMap(txfm3, fn5)
	txfm5 := GetMap(txfm4, fn6)
	txfm6 := GetMap(txfm5, fn7)
	txfm7 := GetMap(txfm6, fn8)
	return txfm7
}

func Pipe9[T1 any, T2 any, T3 any, T4 any, T5 any, T6 any, T7 any, T8 any, T9 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
	fn5 func(T4) (T5, error),
	fn6 func(T5) (T6, error),
	fn7 func(T6) (T7, error),
	fn8 func(T7) (T8, error),
	fn9 func(T8) (T9, error),
) PipeSource[T9] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	txfm4 := GetMap(txfm3, fn5)
	txfm5 := GetMap(txfm4, fn6)
	txfm6 := GetMap(txfm5, fn7)
	txfm7 := GetMap(txfm6, fn8)
	txfm8 := GetMap(txfm7, fn9)
	return txfm8
}

func Pipe10[T1 any, T2 any, T3 any, T4 any, T5 any, T6 any, T7 any, T8 any, T9 any, T10 any](
	fn1 PipeSinkFn[T1],
	fn2 func(T1) (T2, error),
	fn3 func(T2) (T3, error),
	fn4 func(T3) (T4, error),
	fn5 func(T4) (T5, error),
	fn6 func(T5) (T6, error),
	fn7 func(T6) (T7, error),
	fn8 func(T7) (T8, error),
	fn9 func(T8) (T9, error),
	fn10 func(T9) (T10, error),
) PipeSource[T10] {
	src := MakeSource(fn1)
	txfm1 := GetMap(src, fn2)
	txfm2 := GetMap(txfm1, fn3)
	txfm3 := GetMap(txfm2, fn4)
	txfm4 := GetMap(txfm3, fn5)
	txfm5 := GetMap(txfm4, fn6)
	txfm6 := GetMap(txfm5, fn7)
	txfm7 := GetMap(txfm6, fn8)
	txfm8 := GetMap(txfm7, fn9)
	txfm9 := GetMap(txfm8, fn10)
	return txfm9
}
