package main

import "testing"

// ownerOf has no answer on Windows, where TestStateModes is skipped.
func ownerOf(*testing.T, string) int { return -1 }
