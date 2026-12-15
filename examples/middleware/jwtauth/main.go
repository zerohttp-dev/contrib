package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/lestrrat-go/jwx/v3/jwa"
	"github.com/lestrrat-go/jwx/v3/jwk"
	"github.com/redis/go-redis/v9"
	jwxjwtauth "go.zerohttp.dev/contrib/middleware/jwtauth/jwx/v2"
	redisstorage "go.zerohttp.dev/contrib/storage/redis/v2"
	zh "go.zerohttp.dev/zerohttp/v2"
	zjwtauth "go.zerohttp.dev/zerohttp/v2/middleware/jwtauth"
)

func main() {
	// Load the signing key from JWT_SECRET. Set it to a random value of at
	// least 32 bytes for local development and never commit a real secret.
	secret := []byte(os.Getenv("JWT_SECRET"))
	if len(secret) < 32 {
		log.Fatal("JWT_SECRET must be set to a random value of at least 32 bytes")
	}

	// Connect to Redis for token revocation storage
	redisClient := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	// Check Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Fatalf("failed to connect to Redis: %s", err)
	}

	app, err := newApp(secret, redisClient)
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(app.Start(context.Background()))
}

func newApp(secret []byte, redisClient *redis.Client) (*zh.Server, error) {
	app := zh.New()

	key, err := jwk.Import(secret)
	if err != nil {
		return nil, fmt.Errorf("failed to import key: %w", err)
	}

	keySet := jwk.NewSet()
	if err := keySet.AddKey(key); err != nil {
		return nil, fmt.Errorf("failed to add key: %w", err)
	}

	// Create TokenStore using lestrrat-go/jwx with Redis storage. Redis
	// implements storage.Claimer, so refresh token consumption is atomic.
	redisStorage := redisstorage.New(redisClient, redisstorage.Config{
		KeyPrefix: "myapp:",
	})

	cfg := jwxjwtauth.Config{
		KeySet:    keySet,
		Algorithm: jwa.HS256(),
		Storage:   redisStorage,
	}
	tokenStore, err := jwxjwtauth.NewTokenStore(cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create token store: %w", err)
	}

	jwtCfg := zjwtauth.Config{
		Store:           tokenStore,
		RequiredClaims:  []string{"sub"},
		ExcludedPaths:   []string{"/login", "/auth/refresh", "/auth/logout"},
		AccessTokenTTL:  15 * time.Minute,
		RefreshTokenTTL: 7 * 24 * time.Hour,
	}

	// Authenticate all routes; ExcludedPaths keeps the public endpoints open.
	app.Use(zjwtauth.New(jwtCfg))

	// Public login endpoint
	app.POST("/login", loginHandler(jwtCfg))

	// Refresh token endpoint
	app.POST("/auth/refresh", zjwtauth.RefreshTokenHandler(jwtCfg))

	// Logout endpoint
	app.POST("/auth/logout", zjwtauth.LogoutTokenHandler(jwtCfg))

	app.GET("/api/profile", zh.HandlerFunc(profileHandler))

	return app, nil
}

func loginHandler(cfg zjwtauth.Config) zh.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) error {
		var req struct {
			Username string `json:"username"`
			Password string `json:"password"`
		}

		if err := zh.Bind.JSON(r.Body, &req); err != nil {
			return zh.Render.JSON(w, http.StatusBadRequest, zh.M{"error": "invalid request"})
		}

		// Demo credentials
		if req.Username != "alice" || req.Password != "secret" {
			return zh.Render.JSON(w, http.StatusUnauthorized, zh.M{"error": "invalid credentials"})
		}

		// Generate a session ID that links access and refresh tokens
		sessionID := fmt.Sprintf("%s_%d", req.Username, time.Now().UnixNano())

		claims := map[string]any{
			"sub":   req.Username,
			"scope": "read write",
			"sid":   sessionID,
		}

		accessToken, err := zjwtauth.GenerateAccessToken(r, claims, cfg)
		if err != nil {
			return zh.Render.JSON(w, http.StatusInternalServerError, zh.M{"error": "failed to generate token"})
		}

		refreshToken, err := zjwtauth.GenerateRefreshToken(r, claims, cfg)
		if err != nil {
			return zh.Render.JSON(w, http.StatusInternalServerError, zh.M{"error": "failed to generate token"})
		}

		return zh.Render.JSON(w, http.StatusOK, zh.M{
			"access_token":  accessToken,
			"refresh_token": refreshToken,
			"token_type":    "Bearer",
			"expires_in":    int(cfg.AccessTokenTTL.Seconds()),
		})
	}
}

func profileHandler(w http.ResponseWriter, r *http.Request) error {
	jwtClaims := zjwtauth.GetClaims(r)

	return zh.Render.JSON(w, http.StatusOK, zh.M{
		"subject": jwtClaims.Subject(),
		"scopes":  jwtClaims.Scopes(),
		"message": "Hello from lestrrat-go/jwx v3 JWT auth",
	})
}
