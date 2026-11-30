package repository

import (
	"fmt"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/secretbox"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

type AESEncryptor = secretbox.AESEncryptor

func NewAESEncryptor(cfg *config.Config) (service.SecretEncryptor, error) {
	enc, err := secretbox.New(cfg.Totp.EncryptionKey)
	if err != nil {
		return nil, fmt.Errorf("invalid totp encryption key: %w", err)
	}
	return enc, nil
}
