package main

import "errors"

var errNotImplemented = errors.New("not implemented yet")

func runSimulate(args []string) error { return errNotImplemented }
func runGen(args []string) error      { return errNotImplemented }
func runCluster(args []string) error  { return errNotImplemented }
func runConvert(args []string) error  { return errNotImplemented }
