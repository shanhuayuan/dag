package dag

import "fmt"

type Interrupt struct {
	Payload any
	Node    string
}

func (i *Interrupt) Error() string {
	return fmt.Sprintf("minigraph: interrupted at %q: %v", i.Node, i.Payload)
}
