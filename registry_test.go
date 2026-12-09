package evoke

import (
	"fmt"
	"sync"
	"testing"
)

type testWithSlice struct {
	Name string
	Tags []string
}

// Each decode returns its own value, so concurrent decodes don't share
// state. Run with -race.
func TestUnmarshalEventConcurrent(t *testing.T) {
	var er EventRegistry
	RegisterEvent(&er, &testWithSlice{})

	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			name := fmt.Sprint(i)
			e, err := er.UnmarshalEvent("testWithSlice", []byte(`{"Name":"`+name+`","Tags":["`+name+`"]}`))
			if err != nil {
				t.Error(err)
				return
			}
			got := e.(testWithSlice)
			if got.Name != name || len(got.Tags) != 1 || got.Tags[0] != name {
				t.Errorf("decode %s = %+v", name, got)
			}
		}()
	}
	wg.Wait()
}

// A missing field must not keep a value from an earlier decode.
func TestUnmarshalEventStartsEmpty(t *testing.T) {
	var er EventRegistry
	RegisterEvent(&er, &testWithSlice{})
	if _, err := er.UnmarshalEvent("testWithSlice", []byte(`{"Name":"a","Tags":["x"]}`)); err != nil {
		t.Fatal(err)
	}
	e, err := er.UnmarshalEvent("testWithSlice", []byte(`{"Name":"b"}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := e.(testWithSlice); got.Tags != nil {
		t.Errorf("second decode kept tags %v from the first", got.Tags)
	}
}

// Registering by value works as well as by pointer.
func TestRegisterEventByValue(t *testing.T) {
	var er EventRegistry
	RegisterEvent(&er, testOpened{})
	e, err := er.UnmarshalEvent("testOpened", []byte(`{"Name":"a"}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := e.(testOpened); !ok || got.Name != "a" {
		t.Errorf("got %#v", e)
	}
}
