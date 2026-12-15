package drive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/tetral-ai/tetral/internal/dbconnect"
	"github.com/tetral-ai/tetral/internal/drive/skillpackage"
	"github.com/tetral-ai/tetral/internal/workspace"
)

const MaxSkillArchiveBytes int64 = 30_000_000

var ErrSkillArchiveTooLarge = fmt.Errorf("archive exceeds the limit of %d bytes", MaxSkillArchiveBytes)

type Skill struct {
	Name        string
	Description *string
	Error       *string
}

type SkillArchive struct {
	staged *stagedBody
}

func (a *SkillArchive) Remove() { a.staged.remove() }

func (s *Service) StageSkillArchive(archive io.Reader) (*SkillArchive, error) {
	if s.stageDir == "" {
		return nil, errNoStaging
	}
	file, err := s.staged.Create(s.stageDir, skillPrefix+"*")
	if err != nil {
		return nil, fmt.Errorf("drive: stage skill archive: %w", err)
	}
	staged := &stagedBody{path: file.Name(), held: file}
	written, copyErr := io.Copy(file, io.LimitReader(archive, MaxSkillArchiveBytes+1))
	switch {
	case copyErr != nil:
		staged.remove()
		return nil, copyErr
	case written > MaxSkillArchiveBytes:
		staged.remove()
		return nil, ErrSkillArchiveTooLarge
	}
	staged.size = written
	return &SkillArchive{staged: staged}, nil
}

func (s *Service) PublishSkill(ctx context.Context, ws workspace.ID, driveID string, writer Writer, archive *SkillArchive) (Skill, error) {
	d, err := s.Get(ctx, ws, driveID)
	if err != nil {
		return Skill{}, err
	}
	file, err := archive.staged.open()
	if err != nil {
		return Skill{}, err
	}
	defer func() { _ = file.Close() }()
	pkg, err := skillpackage.Read(ctx, file, archive.staged.size)
	if err != nil {
		return Skill{}, err
	}
	folder := d.SkillsPath + pkg.Name + "/"
	writes := make([]Change, 0, len(pkg.Files))
	for _, f := range pkg.Files {
		content, err := s.putSkillFile(ctx, ws, driveID, f)
		if err != nil {
			return Skill{}, err
		}
		writes = append(writes, Change{Path: folder + f.Path, Base: Base{Kind: BaseAny}, ContentSHA256: content.SHA256, Executable: f.Executable})
	}
	if err := s.replaceFolder(ctx, ws, driveID, writer, folder, writes); err != nil {
		return Skill{}, err
	}
	return Skill{Name: pkg.Name, Description: &pkg.Description}, nil
}

func (s *Service) replaceFolder(ctx context.Context, ws workspace.ID, driveID string, writer Writer, folder string, writes []Change) error {
	if err := writer.validate(); err != nil {
		return err
	}
	return s.db.WithWorkspaceTx(ctx, string(ws), "drive.commit", func(tx *dbconnect.Tx) error {
		locked, err := lockDrive(ctx, tx, ws, driveID)
		if err != nil {
			return err
		}
		current, err := currentPathsUnder(ctx, tx, ws, driveID, folder)
		if err != nil {
			return err
		}
		written := make(map[string]bool, len(writes))
		for _, change := range writes {
			written[change.Path] = true
		}
		changes := append(make([]Change, 0, len(writes)+len(current)), writes...)
		for _, path := range current {
			if !written[path] {
				changes = append(changes, Change{Path: path, Delete: true, Base: Base{Kind: BaseAny}})
			}
		}
		_, err = commitLocked(ctx, tx, ws, driveID, locked, writer, ModeAllOrNothing, changes)
		return err
	})
}

func (s *Service) putSkillFile(ctx context.Context, ws workspace.ID, driveID string, f skillpackage.File) (Content, error) {
	body, err := f.Open()
	if err != nil {
		return Content{}, err
	}
	defer func() { _ = body.Close() }()
	return s.PutContent(ctx, ws, driveID, body, f.SizeBytes, "")
}

func currentPathsUnder(ctx context.Context, tx *dbconnect.Tx, ws workspace.ID, driveID, folder string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT path FROM drive_files WHERE workspace_id=$1 AND drive_id=$2 AND path LIKE $3 ORDER BY path`,
		string(ws), driveID, likePrefix(folder))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, err
		}
		paths = append(paths, path)
	}
	return paths, rows.Err()
}

func (s *Service) Skills(ctx context.Context, ws workspace.ID, driveID, after string, limit int) ([]Skill, bool, error) {
	type found struct{ name, sha256 string }
	var rows []found
	err := s.read(ctx, ws, driveID, "drive.skills_list", func(tx *dbconnect.Tx) error {
		result, err := tx.Query(ctx, `SELECT name, f.content_sha256 FROM drives d
			JOIN drive_files f ON f.workspace_id=d.workspace_id AND f.drive_id=d.drive_id
			CROSS JOIN LATERAL (SELECT substr(f.path, length(d.skills_path)+1, greatest(0, length(f.path)-length(d.skills_path)-length('/SKILL.md'))) COLLATE "C" AS name) n
			WHERE d.workspace_id=$1 AND d.drive_id=$2 AND left(f.path, length(d.skills_path))=d.skills_path AND right(f.path, length('/SKILL.md'))='/SKILL.md'
				AND name<>'' AND strpos(name, '/')=0 AND name>$3
			ORDER BY name LIMIT $4`, string(ws), driveID, after, limit+1)
		if err != nil {
			return err
		}
		defer func() { _ = result.Close() }()
		for result.Next() {
			var row found
			if err := result.Scan(&row.name, &row.sha256); err != nil {
				return err
			}
			rows = append(rows, row)
		}
		return result.Err()
	})
	if err != nil {
		return nil, false, err
	}
	more := len(rows) > limit
	rows = rows[:min(len(rows), limit)]
	skills := make([]Skill, 0, len(rows))
	for _, row := range rows {
		skill, err := s.skillEntry(ctx, ws, driveID, row.name, row.sha256)
		if err != nil {
			return nil, false, err
		}
		skills = append(skills, skill)
	}
	return skills, more, nil
}

func (s *Service) Skill(ctx context.Context, ws workspace.ID, driveID, name string) (Skill, error) {
	skillMD, err := s.skillMD(ctx, ws, driveID, name)
	if err != nil {
		return Skill{}, err
	}
	return s.skillEntry(ctx, ws, driveID, name, skillMD.ContentSHA256)
}

func (s *Service) DeleteSkill(ctx context.Context, ws workspace.ID, driveID, name string, writer Writer) error {
	skillMD, err := s.skillMD(ctx, ws, driveID, name)
	if err != nil {
		return err
	}
	return s.replaceFolder(ctx, ws, driveID, writer, strings.TrimSuffix(skillMD.Path, skillpackage.SkillMD), nil)
}

func (s *Service) skillMD(ctx context.Context, ws workspace.ID, driveID, name string) (File, error) {
	d, err := s.Get(ctx, ws, driveID)
	if err != nil {
		return File{}, err
	}
	if name == "" || strings.Contains(name, "/") {
		return File{}, ErrNotFound
	}
	return s.CurrentFile(ctx, ws, driveID, d.SkillsPath+name+"/"+skillpackage.SkillMD)
}

func (s *Service) skillEntry(ctx context.Context, ws workspace.ID, driveID, name, sha256 string) (Skill, error) {
	body, _, err := s.OpenContent(ctx, ws, driveID, sha256)
	if err != nil {
		return Skill{}, err
	}
	defer func() { _ = body.Close() }()
	frontmatter, err := skillpackage.ReadFrontmatter(body)
	var invalid *skillpackage.ValidationError
	switch {
	case errors.As(err, &invalid):
		return Skill{Name: name, Error: &invalid.Message}, nil
	case err != nil:
		return Skill{}, err
	}
	return Skill{Name: name, Description: &frontmatter.Description}, nil
}
