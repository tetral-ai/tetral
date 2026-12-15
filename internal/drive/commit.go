package drive

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/id"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const NoticeChannel = "tetral_drive_changed"

type Mode int

const (
	ModeMachine Mode = iota
	ModeAllOrNothing
)

type BaseKind int

const (
	BaseHash BaseKind = iota
	BaseMustNotExist
	BaseAny
)

type Base struct {
	Kind   BaseKind
	SHA256 string
}

type Change struct {
	Path          string
	Delete        bool
	Base          Base
	ContentSHA256 string
	Executable    bool
}

type Reason string

const (
	ReasonPathRule Reason = "path_rule"
	ReasonConflict Reason = "conflict"
	ReasonLimit    Reason = "limit"
)

type CurrentVersion struct {
	VersionID     string
	ContentSHA256 *string
	SizeBytes     int64
	Executable    bool
	Writer        Writer
}

type ChangeResult struct {
	Accepted   bool
	NewVersion bool
	VersionID  *string
	Reason     Reason
	Rule       string
	Current    *CurrentVersion
}

type CommitResult struct {
	Seq     *int64
	Results []ChangeResult
}

func (s *Service) Commit(ctx context.Context, ws workspace.ID, driveID string, writer Writer, mode Mode, changes []Change) (CommitResult, error) {
	if err := writer.validate(); err != nil {
		return CommitResult{}, err
	}
	var result CommitResult
	err := s.db.WithWorkspaceTx(ctx, string(ws), "drive.commit", func(tx *dbconnect.Tx) error {
		locked, err := lockDrive(ctx, tx, ws, driveID)
		if err != nil {
			return err
		}
		result, err = commitLocked(ctx, tx, ws, driveID, locked, writer, mode, changes)
		return err
	})
	return result, err
}

type commit struct {
	ctx        context.Context
	tx         *dbconnect.Tx
	ws         workspace.ID
	driveID    string
	writer     Writer
	drive      lockedDrive
	time       time.Time
	seq        int64
	sizes      map[string]int64
	workspace  *workspaceUsage
	deltaBytes int64
	deltaFiles int64
	state      driveState
	applied    []appliedChange
}

type workspaceUsage struct{ bytes, files int64 }

type currentFile struct {
	foldKey    string
	versionID  string
	sha256     string
	size       int64
	executable bool
}

type driveState struct {
	files          map[string]*currentFile
	byFold         map[string]string
	below          map[string][]string
	versions       map[string]*CurrentVersion
	deleted        map[string]bool
	created        map[string]string
	createdFolders map[string]bool
}

type appliedChange struct {
	path             string
	operation        Operation
	versionID        string
	sha256           string
	size             int64
	executable       bool
	created, deleted bool
}

func commitLocked(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, driveID string, locked lockedDrive, writer Writer, mode Mode, changes []Change) (CommitResult, error) {
	seen := make(map[string]struct{}, len(changes))
	var hashes []string
	for _, change := range changes {
		if _, dup := seen[change.Path]; dup {
			return CommitResult{}, fmt.Errorf("drive: path %q appears twice in one commit", change.Path)
		}
		seen[change.Path] = struct{}{}
		if !change.Delete {
			hashes = append(hashes, change.ContentSHA256)
		}
	}
	c := &commit{ctx: ctx, tx: tx, ws: ws, driveID: driveID, writer: writer, drive: locked, seq: locked.lastSeq + 1, sizes: map[string]int64{}}
	if _, err := tx.ExecContext(ctx, `SET LOCAL plan_cache_mode = force_custom_plan`); err != nil {
		return CommitResult{}, err
	}
	if err := c.checkContent(hashes); err != nil {
		return CommitResult{}, err
	}
	if err := tx.QueryRow(ctx, `SELECT greatest(clock_timestamp(),last_commit_at) FROM drives WHERE workspace_id=$1 AND drive_id=$2`, string(ws), driveID).Scan(&c.time); err != nil {
		return CommitResult{}, err
	}
	if err := c.load(changes); err != nil {
		return CommitResult{}, err
	}
	order := make([]int, 0, len(changes))
	for _, deletions := range []bool{true, false} {
		for i, change := range changes {
			if change.Delete == deletions {
				order = append(order, i)
			}
		}
	}
	results := make([]ChangeResult, len(changes))
	for _, i := range order {
		result, err := c.decide(changes[i])
		if err != nil {
			return CommitResult{}, err
		}
		if !result.Accepted && mode == ModeAllOrNothing {
			return CommitResult{}, &CommitRejectedError{Index: i, Path: changes[i].Path, Result: result}
		}
		results[i] = result
	}
	if err := c.write(); err != nil {
		return CommitResult{}, err
	}
	out := CommitResult{Results: results}
	if len(c.applied) > 0 {
		out.Seq = &c.seq
	}
	return out, nil
}

func (c *commit) checkContent(hashes []string) error {
	if len(hashes) == 0 {
		return nil
	}
	rows, err := c.tx.Query(c.ctx, `SELECT content_sha256,size_bytes FROM drive_contents WHERE workspace_id=$1 AND drive_id=$2 AND content_sha256=ANY($3)`,
		string(c.ws), c.driveID, hashes)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sha string
		var size int64
		if err := rows.Scan(&sha, &size); err != nil {
			return err
		}
		c.sizes[sha] = size
	}
	if err := rows.Err(); err != nil {
		return err
	}
	var missing []string
	reported := map[string]bool{}
	for _, sha := range hashes {
		if _, held := c.sizes[sha]; !held && !reported[sha] {
			missing, reported[sha] = append(missing, sha), true
		}
	}
	if len(missing) > 0 {
		return &ContentMissingError{MissingSHA256: missing}
	}
	return nil
}

func (c *commit) load(changes []Change) error {
	c.state = driveState{
		files: map[string]*currentFile{}, byFold: map[string]string{},
		below:    map[string][]string{},
		versions: map[string]*CurrentVersion{}, deleted: map[string]bool{},
		created: map[string]string{}, createdFolders: map[string]bool{},
	}
	var paths, keys, ruleKeys []string
	looked, belowLooked := map[string]bool{}, map[string]bool{}
	for _, change := range changes {
		if storable(change.Path) {
			paths = append(paths, change.Path)
		}
		if CheckPath(change.Path) != "" {
			continue
		}
		key := FoldKey(change.Path)
		if !belowLooked[key] {
			belowLooked[key] = true
			ruleKeys = append(ruleKeys, key)
		}
		for _, k := range append(folderFoldKeys(change.Path), key) {
			if !looked[k] {
				looked[k] = true
				keys = append(keys, k)
			}
		}
	}
	ws, drive := string(c.ws), c.driveID
	rows, err := c.tx.Query(c.ctx, `SELECT path,fold_key,version_id,content_sha256,size_bytes,executable FROM drive_files
		WHERE workspace_id=$1 AND drive_id=$2 AND (path=ANY($3) OR fold_key=ANY($4))`, ws, drive, paths, keys)
	if err != nil {
		return err
	}
	err = scanAll(rows, func(scan func(...any) error) error {
		var path string
		var file currentFile
		if err := scan(&path, &file.foldKey, &file.versionID, &file.sha256, &file.size, &file.executable); err != nil {
			return err
		}
		c.state.files[path], c.state.byFold[file.foldKey] = &file, path
		return nil
	})
	if err != nil {
		return err
	}
	if err := c.loadBelow(changes, ruleKeys); err != nil {
		return err
	}
	rows, err = c.tx.Query(c.ctx, `SELECT path,version_id,content_sha256,size_bytes,executable,writer_kind,writer_id,writer_computer_id FROM drive_versions v
		WHERE workspace_id=$1 AND drive_id=$2 AND path=ANY($3) AND superseded_at IS NULL AND `+keptVersion("v"), ws, drive, paths)
	if err != nil {
		return err
	}
	return scanAll(rows, func(scan func(...any) error) error {
		var path string
		var v CurrentVersion
		var sha, computer sql.NullString
		if err := scan(&path, &v.VersionID, &sha, &v.SizeBytes, &v.Executable, &v.Writer.Kind, &v.Writer.ID, &computer); err != nil {
			return err
		}
		if sha.Valid {
			v.ContentSHA256 = &sha.String
		}
		v.Writer.ComputerID = computer.String
		c.state.versions[path] = &v
		return nil
	})
}

func (c *commit) loadBelow(changes []Change, keys []string) error {
	deletable := map[string]int32{}
	for _, change := range changes {
		if file := c.state.files[change.Path]; change.Delete && file != nil {
			for i := range len(file.foldKey) {
				if file.foldKey[i] == '/' {
					deletable[file.foldKey[:i]]++
				}
			}
		}
	}
	limits := make([]int32, len(keys))
	for i, key := range keys {
		limits[i] = deletable[key] + 1
	}
	rows, err := c.tx.Query(c.ctx, `SELECT k.key,f.path FROM unnest($3::text[],$4::int[]) AS k(key,lim)
		CROSS JOIN LATERAL (SELECT path FROM drive_files WHERE workspace_id=$1 AND drive_id=$2
			AND fold_key ~>=~ (k.key||'/') AND fold_key ~<~ (k.key||'0') ORDER BY fold_key USING ~<~ LIMIT k.lim) f`,
		string(c.ws), c.driveID, keys, limits)
	if err != nil {
		return err
	}
	return scanAll(rows, func(scan func(...any) error) error {
		var key, path string
		if err := scan(&key, &path); err != nil {
			return err
		}
		c.state.below[key] = append(c.state.below[key], path)
		return nil
	})
}

func scanAll(rows *dbconnect.Rows, each func(scan func(...any) error) error) error {
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := each(rows.Scan); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (c *commit) decide(change Change) (ChangeResult, error) {
	current := c.state.files[change.Path]
	if (change.Delete && current == nil) ||
		(!change.Delete && current != nil && current.sha256 == change.ContentSHA256 && current.executable == change.Executable) {
		version := c.state.versions[change.Path]
		if version == nil {
			return ChangeResult{Accepted: true}, nil
		}
		return ChangeResult{Accepted: true, VersionID: &version.VersionID}, nil
	}
	if rule := c.pathRule(change.Path); rule != "" {
		return c.reject(change.Path, ReasonPathRule, rule), nil
	}
	switch change.Base.Kind {
	case BaseHash:
		if current == nil || current.sha256 != change.Base.SHA256 {
			return c.reject(change.Path, ReasonConflict, ""), nil
		}
	case BaseMustNotExist:
		if current != nil {
			return c.reject(change.Path, ReasonConflict, ""), nil
		}
	}
	var deltaBytes, deltaFiles int64
	switch {
	case change.Delete:
		deltaBytes, deltaFiles = -current.size, -1
	case current == nil:
		deltaBytes, deltaFiles = c.sizes[change.ContentSHA256], 1
	default:
		deltaBytes = c.sizes[change.ContentSHA256] - current.size
	}
	if deltaBytes > 0 || deltaFiles > 0 {
		if rule, err := c.limitRule(deltaBytes, deltaFiles); err != nil || rule != "" {
			if err != nil {
				return ChangeResult{}, err
			}
			return c.reject(change.Path, ReasonLimit, rule), nil
		}
	}
	versionID := c.apply(change, current)
	c.deltaBytes += deltaBytes
	c.deltaFiles += deltaFiles
	c.drive.usageBytes += deltaBytes
	c.drive.usageFiles += deltaFiles
	if c.workspace != nil {
		c.workspace.bytes += deltaBytes
		c.workspace.files += deltaFiles
	}
	return ChangeResult{Accepted: true, NewVersion: true, VersionID: &versionID}, nil
}

func (c *commit) reject(path string, reason Reason, rule string) ChangeResult {
	return ChangeResult{Reason: reason, Rule: rule, Current: c.state.versions[path]}
}

func (c *commit) pathRule(path string) string {
	if rule := CheckPath(path); rule != "" {
		return rule
	}
	key := FoldKey(path)
	if other, ok := c.state.fileAt(key); ok && other != path {
		return ruleFoldCollision
	}
	for _, folder := range folderFoldKeys(path) {
		if _, ok := c.state.fileAt(folder); ok {
			return ruleFileAtFolder
		}
	}
	if c.state.filesBelow(key) {
		return ruleFilesBelowPath
	}
	return ""
}

func (s *driveState) fileAt(key string) (string, bool) {
	if path, ok := s.byFold[key]; ok && !s.deleted[path] {
		return path, true
	}
	path, ok := s.created[key]
	return path, ok
}

func (s *driveState) filesBelow(key string) bool {
	if s.createdFolders[key] {
		return true
	}
	for _, path := range s.below[key] {
		if !s.deleted[path] {
			return true
		}
	}
	return false
}

func (c *commit) limitRule(deltaBytes, deltaFiles int64) (string, error) {
	if c.workspace == nil {
		usage := &workspaceUsage{}
		if _, err := c.tx.ExecContext(c.ctx, `INSERT INTO drive_workspace_usage(workspace_id) VALUES ($1) ON CONFLICT (workspace_id) DO NOTHING`, string(c.ws)); err != nil {
			return "", err
		}
		if err := c.tx.QueryRow(c.ctx, `SELECT bytes,files FROM drive_workspace_usage WHERE workspace_id=$1 FOR UPDATE`, string(c.ws)).Scan(&usage.bytes, &usage.files); err != nil {
			return "", err
		}
		usage.bytes += c.deltaBytes
		usage.files += c.deltaFiles
		c.workspace = usage
	}
	switch {
	case deltaBytes > 0 && c.drive.maxBytes.Valid && c.drive.usageBytes+deltaBytes > c.drive.maxBytes.Int64:
		return fmt.Sprintf("the drive's max_bytes limit of %d bytes", c.drive.maxBytes.Int64), nil
	case deltaFiles > 0 && c.drive.maxFiles.Valid && c.drive.usageFiles+deltaFiles > c.drive.maxFiles.Int64:
		return fmt.Sprintf("the drive's max_files limit of %d files", c.drive.maxFiles.Int64), nil
	case deltaBytes > 0 && c.workspace.bytes+deltaBytes > WorkspaceMaxBytes:
		return fmt.Sprintf("the workspace limit of %d bytes", WorkspaceMaxBytes), nil
	case deltaFiles > 0 && c.workspace.files+deltaFiles > WorkspaceMaxFiles:
		return fmt.Sprintf("the workspace limit of %d files", WorkspaceMaxFiles), nil
	}
	return "", nil
}

func (c *commit) apply(change Change, current *currentFile) string {
	applied := appliedChange{path: change.Path, operation: OperationModified, versionID: id.New("dver_"),
		sha256: change.ContentSHA256, size: c.sizes[change.ContentSHA256], executable: change.Executable}
	switch {
	case change.Delete:
		applied.operation, applied.sha256, applied.size, applied.executable, applied.deleted = OperationDeleted, "", 0, false, true
		c.state.deleted[change.Path] = true
	case current == nil:
		applied.operation, applied.created = OperationCreated, true
		key := FoldKey(change.Path)
		c.state.created[key] = change.Path
		for i := range len(key) {
			if key[i] == '/' {
				c.state.createdFolders[key[:i]] = true
			}
		}
	}
	c.applied = append(c.applied, applied)
	return applied.versionID
}

func (c *commit) write() error {
	if len(c.applied) == 0 {
		return nil
	}
	ws, drive := string(c.ws), c.driveID
	var paths, versionIDs, operations, hashes []string
	var sizes []int64
	var executables []bool
	var indexes []int32
	var deleted, created, createdKeys, createdVersions, createdHashes, modified, modifiedVersions, modifiedHashes []string
	var createdSizes, modifiedSizes []int64
	var createdExecutables, modifiedExecutables []bool
	for i, a := range c.applied {
		paths, versionIDs, operations, hashes = append(paths, a.path), append(versionIDs, a.versionID), append(operations, string(a.operation)), append(hashes, a.sha256)
		sizes, executables, indexes = append(sizes, a.size), append(executables, a.executable), append(indexes, int32(i)) //nolint:gosec
		switch {
		case a.deleted:
			deleted = append(deleted, a.path)
		case a.created:
			created, createdKeys, createdVersions, createdHashes = append(created, a.path), append(createdKeys, FoldKey(a.path)), append(createdVersions, a.versionID), append(createdHashes, a.sha256)
			createdSizes, createdExecutables = append(createdSizes, a.size), append(createdExecutables, a.executable)
		default:
			modified, modifiedVersions, modifiedHashes = append(modified, a.path), append(modifiedVersions, a.versionID), append(modifiedHashes, a.sha256)
			modifiedSizes, modifiedExecutables = append(modifiedSizes, a.size), append(modifiedExecutables, a.executable)
		}
	}
	writer := writerArgs(c.writer)
	statements := []struct {
		skip  bool
		query string
		args  []any
	}{
		{false, `UPDATE drive_versions SET superseded_at=CASE WHEN operation='deleted' AND created_at < $4::timestamptz - ` + retentionInterval + ` THEN created_at ELSE $4 END
			WHERE workspace_id=$1 AND drive_id=$2 AND path=ANY($3) AND superseded_at IS NULL`, []any{ws, drive, paths, c.time}},
		{false, `INSERT INTO drive_versions(workspace_id,drive_id,version_id,path,operation,content_sha256,size_bytes,executable,writer_kind,writer_id,writer_computer_id,created_at,seq)
			SELECT $1,$2,u.version_id,u.path,u.operation,NULLIF(u.sha,''),u.size,u.executable,$9,$10,$11,$12,$13
			FROM unnest($3::text[],$4::text[],$5::text[],$6::text[],$7::bigint[],$8::boolean[]) AS u(version_id,path,operation,sha,size,executable)`,
			[]any{ws, drive, versionIDs, paths, operations, hashes, sizes, executables, writer[0], writer[1], writer[2], c.time, c.seq}},
		{len(deleted) == 0, `DELETE FROM drive_files WHERE workspace_id=$1 AND drive_id=$2 AND path=ANY($3)`, []any{ws, drive, deleted}},
		{len(created) == 0, `INSERT INTO drive_files(workspace_id,drive_id,path,fold_key,version_id,content_sha256,size_bytes,executable)
			SELECT $1,$2,u.path,u.fold_key,u.version_id,u.sha,u.size,u.executable
			FROM unnest($3::text[],$4::text[],$5::text[],$6::text[],$7::bigint[],$8::boolean[]) AS u(path,fold_key,version_id,sha,size,executable)`,
			[]any{ws, drive, created, createdKeys, createdVersions, createdHashes, createdSizes, createdExecutables}},
		{len(modified) == 0, `UPDATE drive_files f SET version_id=u.version_id,content_sha256=u.sha,size_bytes=u.size,executable=u.executable
			FROM unnest($3::text[],$4::text[],$5::text[],$6::bigint[],$7::boolean[]) AS u(path,version_id,sha,size,executable)
			WHERE f.workspace_id=$1 AND f.drive_id=$2 AND f.path=u.path`,
			[]any{ws, drive, modified, modifiedVersions, modifiedHashes, modifiedSizes, modifiedExecutables}},
		{false, `INSERT INTO drive_changes(workspace_id,drive_id,seq,change_index,path,operation,version_id,content_sha256,size_bytes,executable,writer_kind,writer_id,writer_computer_id,created_at)
			SELECT $1,$2,$3,u.change_index,u.path,u.operation,u.version_id,NULLIF(u.sha,''),u.size,u.executable,$11,$12,$13,$14
			FROM unnest($4::int[],$5::text[],$6::text[],$7::text[],$8::text[],$9::bigint[],$10::boolean[]) AS u(change_index,path,operation,version_id,sha,size,executable)`,
			[]any{ws, drive, c.seq, indexes, paths, operations, versionIDs, hashes, sizes, executables, writer[0], writer[1], writer[2], c.time}},
		{c.deltaBytes == 0 && c.deltaFiles == 0, `UPDATE drives SET usage_bytes=usage_bytes+$3,usage_files=usage_files+$4 WHERE workspace_id=$1 AND drive_id=$2`,
			[]any{ws, drive, c.deltaBytes, c.deltaFiles}},
		{c.deltaBytes == 0 && c.deltaFiles == 0, `UPDATE drive_workspace_usage SET bytes=bytes+$2,files=files+$3 WHERE workspace_id=$1`,
			[]any{ws, c.deltaBytes, c.deltaFiles}},
		{false, `UPDATE drives SET last_seq=$3,last_commit_at=$4 WHERE workspace_id=$1 AND drive_id=$2`, []any{ws, drive, c.seq, c.time}},
	}
	for _, statement := range statements {
		if statement.skip {
			continue
		}
		if _, err := c.tx.ExecContext(c.ctx, statement.query, statement.args...); err != nil {
			return err
		}
	}
	if err := c.pruneVersions(paths); err != nil {
		return err
	}
	notice, err := json.Marshal(Notice{WorkspaceID: ws, DriveID: drive, Seq: c.seq})
	if err != nil {
		return err
	}
	_, err = c.tx.ExecContext(c.ctx, `SELECT pg_notify($1,$2)`, NoticeChannel, string(notice))
	return err
}

func (c *commit) pruneVersions(paths []string) error {
	ws, drive := string(c.ws), c.driveID
	rows, err := c.tx.Query(c.ctx, `SELECT version_id FROM (SELECT version_id,row_number() OVER (PARTITION BY path ORDER BY created_at DESC,seq DESC) AS n
		FROM drive_versions v WHERE workspace_id=$1 AND drive_id=$2 AND path=ANY($3) AND superseded_at IS NOT NULL AND `+keptVersion("v")+`) old
		WHERE n > $4`, ws, drive, paths, keptOldVersions)
	if err != nil {
		return err
	}
	var pruned []string
	err = scanAll(rows, func(scan func(...any) error) error {
		var versionID string
		if err := scan(&versionID); err != nil {
			return err
		}
		pruned = append(pruned, versionID)
		return nil
	})
	if err != nil || len(pruned) == 0 {
		return err
	}
	_, err = c.tx.ExecContext(c.ctx, `DELETE FROM drive_versions WHERE workspace_id=$1 AND drive_id=$2 AND version_id=ANY($3)`, ws, drive, pruned)
	return err
}
