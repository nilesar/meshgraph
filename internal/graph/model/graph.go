package model

import "errors"

var(
	ErrVertexNotFound = errors.New("vertex not found")
	ErrVertexExists   = errors.New("vertex already exists")
	ErrEdgeNotFound   = errors.New("edge not found")
	ErrEdgeExists     = errors.New("edge already exists")
	ErrInvalidInput   = errors.New("invalid graph input")
)

type Direction uint8


const (
	DirectionOut Direction = iota
	DirectionIn
	DirectionBoth
)

type Vertex struct{
	ID       string 
	Label    string
	Properties map[string]string
	Version  int64
}

type Edge struct {
	ID         string
	SourceID   string
	TargetID   string
	Relation   string
	Properties map[string]string
	Version    int64
}