package device

import (
	"golang.org/x/crypto/bcrypt"

	"iot/internal/contracts"
)

func HashSecret(secret string) (string, error) {
	if err := contracts.ValidateDeviceSecret(secret); err != nil {
		return "", err
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(secret), bcrypt.DefaultCost)
	return string(hash), err
}

func VerifySecret(hash, secret string) bool {
	return hash != "" && contracts.ValidateDeviceSecret(secret) == nil && bcrypt.CompareHashAndPassword([]byte(hash), []byte(secret)) == nil
}
