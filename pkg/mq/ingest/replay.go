package ingest

// IngressHeadSubject 只构造未关闭原始位置的入口决定头。重放资格核对仅使用该键的 INFO 计数。
func IngressHeadSubject(g Guard, seq int64) (string, error) {
	key, err := locate(g, seq, "ingress")
	if err != nil {
		return "", err
	}
	return key.base + ".head", nil
}
