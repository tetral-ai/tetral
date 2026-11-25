// Package environment owns Environment template CRUD.
//
// The environments table holds the public template and current generation.
// An Environment declares packages, networking and metadata; Engine stores
// them and never builds or verifies a machine image from them.
package environment
