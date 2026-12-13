package protocol

type ReceivedToolStatus struct {
	Status ToolStatus
	Size   int
	tree   *value
}

func DecodeReceivedToolStatus(data []byte) (ReceivedToolStatus, error) {
	var tree *value
	status, err := decodeReport(data, toolStatus, toolTokens(func(s ToolStatus, v *value) error {
		tree = v
		return checkToolStatus(s, v)
	}))
	if err != nil {
		return ReceivedToolStatus{}, err
	}
	return ReceivedToolStatus{Status: status, Size: compactSize(tree), tree: tree}, nil
}

func (r ReceivedToolStatus) Helper() Optional[HelperEnvelope] {
	switch s := r.Status.(type) {
	case ExecutionReport:
		return s.Result
	case ControlReport:
		return s.Result
	}
	return Optional[HelperEnvelope]{}
}

func (r ReceivedToolStatus) Image() (MediaResult, bool) {
	helper := r.Helper()
	if !helper.Set || helper.Value.Tool != ToolViewImage {
		return MediaResult{}, false
	}
	media, ok := helper.Value.Result.(MediaResult)
	return media, ok
}

func (r ReceivedToolStatus) WithAttachment(reference []byte) (ReceivedToolStatus, error) {
	attachment, err := parse(reference)
	if err != nil {
		return ReceivedToolStatus{}, err
	}
	helper, _ := r.tree.get("result")
	inner, _ := helper.get("result")
	if _, ok := inner.get("data_base64"); !ok {
		return r, nil
	}
	stored := *inner
	stored.members = make([]member, 0, len(inner.members))
	for _, m := range inner.members {
		if m.key == "data_base64" {
			m = member{key: "attachment", value: attachment}
		}
		stored.members = append(stored.members, m)
	}
	r.tree = replaceMember(r.tree, "result", replaceMember(helper, "result", &stored))
	return r, nil
}

func replaceMember(v *value, key string, replacement *value) *value {
	out := *v
	out.members = append([]member(nil), v.members...)
	for i := range out.members {
		if out.members[i].key == key {
			out.members[i].value = replacement
		}
	}
	return &out
}

func (r ReceivedToolStatus) Body() []byte { return appendValue(nil, r.tree) }

func (r ReceivedToolStatus) ResultJSON() []byte {
	helper, ok := r.tree.get("result")
	if !ok {
		return nil
	}
	return appendValue(nil, helper)
}
