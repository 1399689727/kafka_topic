package main

import "fmt"

func main() {

	a := []int{1, 2, 3, 4}

	fmt.Println(len(a), a[(len(a)-2):(len(a)-1)])
}