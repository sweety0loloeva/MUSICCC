package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	tgbot "github.com/go-telegram/bot"
	"github.com/go-telegram/bot/models"
	"github.com/joho/godotenv"
	_ "github.com/mattn/go-sqlite3"
)

const tracksPerPage = 10

type Config struct {
	BotToken           string
	AllowedUserID      int64
	SpotifyClientID    string
	SpotifyClientSec   string
	SpotifyRedirectURI string
	CookiesFilePath    string
	DataDir            string
	DownloadDir        string
	DBPath             string
	SpotifyCachePath   string
}

type SpotifyToken struct {
	AccessToken  string `json:"access_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int64  `json:"expires_in"`
	RefreshToken string `json:"refresh_token"`
	Scope        string `json:"scope"`
	ExpiresAt    int64  `json:"expires_at"`
}

type SpotifyArtist struct {
	Name string `json:"name"`
}

type SpotifyImage struct {
	URL string `json:"url"`
}

type SpotifyAlbum struct {
	Images []SpotifyImage `json:"images"`
}

type SpotifyTrack struct {
	ID      string          `json:"id"`
	Name    string          `json:"name"`
	Artists []SpotifyArtist `json:"artists"`
	Album   SpotifyAlbum    `json:"album"`
}

type SpotifyPlaylist struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type UserJob struct {
	Cancel context.CancelFunc
	Done   chan struct{}
}

type App struct {
	cfg        Config
	db         *sql.DB
	bot        *tgbot.Bot
	httpClient *http.Client

	mu                 sync.RWMutex
	refreshMu          sync.Mutex
	spotifyToken       *SpotifyToken
	activeJobs         map[int64]*UserJob
	userTrackLists     map[int64]map[string][]SpotifyTrack
	playlistIDByKey    map[int64]map[string]string
	searchedTracks     map[string]SpotifyTrack
	waitingSearchInput map[int64]bool
}

func loadConfig() (Config, error) {
	_ = godotenv.Load()

	token := strings.TrimSpace(os.Getenv("BOT_TOKEN"))
	if token == "" {
		return Config{}, errors.New("BOT_TOKEN не задан в .env")
	}

	adminIDStr := strings.TrimSpace(os.Getenv("ALLOWED_USER_ID"))
	adminID, err := strconv.ParseInt(adminIDStr, 10, 64)
	if err != nil || adminID == 0 {
		return Config{}, errors.New("ALLOWED_USER_ID должен быть корректным числовым Telegram ID")
	}

	clientID := strings.TrimSpace(os.Getenv("SPOTIFY_CLIENT_ID"))
	clientSec := strings.TrimSpace(os.Getenv("SPOTIFY_CLIENT_SECRET"))
	if clientID == "" || clientSec == "" {
		return Config{}, errors.New("SPOTIFY_CLIENT_ID и SPOTIFY_CLIENT_SECRET должны быть заданы в .env")
	}

	redirectURI := strings.TrimSpace(os.Getenv("SPOTIFY_REDIRECT_URI"))
	if redirectURI == "" {
		redirectURI = "http://127.0.0.1:8888/callback"
	}

	dataDir := envOrDefault("DATA_DIR", "./data")
	downloadDir := envOrDefault("DOWNLOAD_DIR", filepath.Join(dataDir, "downloads"))
	dbPath := envOrDefault("DB_PATH", filepath.Join(dataDir, "bot_data.db"))
	cachePath := envOrDefault("SPOTIFY_CACHE_PATH", filepath.Join(dataDir, "spotify_cache.json"))
	cookiesPath := envOrDefault("COOKIES_FILE_PATH", "./cookies.txt")

	return Config{
		BotToken:           token,
		AllowedUserID:      adminID,
		SpotifyClientID:    clientID,
		SpotifyClientSec:   clientSec,
		SpotifyRedirectURI: redirectURI,
		CookiesFilePath:    cookiesPath,
		DataDir:            dataDir,
		DownloadDir:        downloadDir,
		DBPath:             dbPath,
		SpotifyCachePath:   cachePath,
	}, nil
}

func envOrDefault(key, def string) string {
	val := strings.TrimSpace(os.Getenv(key))
	if val == "" {
		return def
	}
	return val
}

func shortKey(raw string) string {
	sum := sha1.Sum([]byte(raw))
	return hex.EncodeToString(sum[:])[:10]
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatalf("Ошибка конфигурации: %v", err)
	}

	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		log.Fatalf("Не удалось создать DATA_DIR: %v", err)
	}
	if err := os.MkdirAll(cfg.DownloadDir, 0o755); err != nil {
		log.Fatalf("Не удалось создать DOWNLOAD_DIR: %v", err)
	}

	db, err := sql.Open("sqlite3", cfg.DBPath+"?_foreign_keys=on&_busy_timeout=5000")
	if err != nil {
		log.Fatalf("Ошибка открытия БД: %v", err)
	}
	defer db.Close()

	if err := initDB(db); err != nil {
		log.Fatalf("Ошибка инициализации БД: %v", err)
	}

	app := &App{
		cfg:                cfg,
		db:                 db,
		httpClient:         &http.Client{Timeout: 30 * time.Second},
		activeJobs:         make(map[int64]*UserJob),
		userTrackLists:     make(map[int64]map[string][]SpotifyTrack),
		playlistIDByKey:    make(map[int64]map[string]string),
		searchedTracks:     make(map[string]SpotifyTrack),
		waitingSearchInput: make(map[int64]bool),
	}

	app.loadSpotifyTokenFromDisk()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	opts := []tgbot.Option{
		tgbot.WithDefaultHandler(app.handleUpdate),
	}
	b, err := tgbot.New(cfg.BotToken, opts...)
	if err != nil {
		log.Fatalf("Ошибка создания Telegram-бота: %v", err)
	}
	app.bot = b

	_, _ = b.SetMyCommands(ctx, &tgbot.SetMyCommandsParams{
		Commands: []models.BotCommand{
			{Command: "start", Description: "Главное меню"},
			{Command: "login", Description: "Привязать Spotify"},
			{Command: "search", Description: "Поиск трека"},
			{Command: "playlists", Description: "Плейлисты и любимые треки"},
		},
	})

	log.Println("Бот запущен...")
	b.Start(ctx)
	log.Println("Бот остановлен.")
}

func initDB(db *sql.DB) error {
	schema := `
CREATE TABLE IF NOT EXISTS allowed_users (
	username TEXT PRIMARY KEY,
	added_by INTEGER
);

CREATE TABLE IF NOT EXISTS track_cache (
	spotify_track_id TEXT PRIMARY KEY,
	title TEXT,
	artist TEXT,
	telegram_file_id TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bot_visits (
	user_id INTEGER PRIMARY KEY,
	username TEXT,
	full_name TEXT,
	first_seen TEXT,
	last_seen TEXT,
	visit_count INTEGER DEFAULT 1
);

CREATE TABLE IF NOT EXISTS search_logs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	user_id INTEGER,
	username TEXT,
	query TEXT,
	created_at TEXT
);

CREATE TABLE IF NOT EXISTS activity_logs (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	user_id INTEGER,
	username TEXT,
	action TEXT,
	details TEXT,
	created_at TEXT
);
`
	_, err := db.Exec(schema)
	return err
}

func (a *App) isAdmin(u *models.User) bool {
	return u != nil && u.ID == a.cfg.AllowedUserID
}

func (a *App) isAllowed(u *models.User) bool {
	if u == nil {
		return false
	}
	if a.isAdmin(u) {
		return true
	}
	clean := cleanUsername(u.Username)
	if clean == "" {
		return false
	}
	var exists int
	err := a.db.QueryRow(`SELECT 1 FROM allowed_users WHERE username = ?`, clean).Scan(&exists)
	return err == nil
}

func cleanUsername(raw string) string {
	s := strings.TrimSpace(strings.ToLower(raw))
	return strings.TrimPrefix(s, "@")
}

func (a *App) addAllowedUser(raw string, addedBy int64) string {
	clean := cleanUsername(raw)
	if clean == "" {
		return ""
	}
	_, _ = a.db.Exec(`INSERT OR IGNORE INTO allowed_users (username, added_by) VALUES (?, ?)`, clean, addedBy)
	return clean
}

func (a *App) removeAllowedUser(raw string) (bool, string) {
	clean := cleanUsername(raw)
	if clean == "" {
		return false, ""
	}
	res, err := a.db.Exec(`DELETE FROM allowed_users WHERE username = ?`, clean)
	if err != nil {
		return false, clean
	}
	n, _ := res.RowsAffected()
	return n > 0, clean
}

func (a *App) listAllowedUsers() []string {
	rows, err := a.db.Query(`SELECT username FROM allowed_users ORDER BY username`)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var list []string
	for rows.Next() {
		var u string
		if rows.Scan(&u) == nil {
			list = append(list, u)
		}
	}
	return list
}

func formatUserTag(u *models.User) string {
	if u == nil {
		return "unknown"
	}
	if u.Username != "" {
		return "@" + u.Username
	}
	return fmt.Sprintf("id:%d", u.ID)
}

func formatFullName(u *models.User) string {
	if u == nil {
		return ""
	}
	name := strings.TrimSpace(u.FirstName + " " + u.LastName)
	if name == "" {
		return "—"
	}
	return name
}

func (a *App) logUserVisit(u *models.User) {
	if u == nil {
		return
	}
	now := time.Now().Format("2006-01-02 15:04:05")
	uname := formatUserTag(u)
	if u.Username == "" {
		uname = "(без @username)"
	}
	fname := formatFullName(u)

	var cnt int
	err := a.db.QueryRow(`SELECT visit_count FROM bot_visits WHERE user_id = ?`, u.ID).Scan(&cnt)
	if err == nil {
		_, _ = a.db.Exec(`
			UPDATE bot_visits
			SET username = ?, full_name = ?, last_seen = ?, visit_count = ?
			WHERE user_id = ?
		`, uname, fname, now, cnt+1, u.ID)
	} else {
		_, _ = a.db.Exec(`
			INSERT INTO bot_visits (user_id, username, full_name, first_seen, last_seen, visit_count)
			VALUES (?, ?, ?, ?, ?, 1)
		`, u.ID, uname, fname, now, now)
	}
}

func (a *App) logSearchQuery(u *models.User, query string) {
	if u == nil {
		return
	}
	now := time.Now().Format("2006-01-02 15:04:05")
	_, _ = a.db.Exec(`
		INSERT INTO search_logs (user_id, username, query, created_at)
		VALUES (?, ?, ?, ?)
	`, u.ID, formatUserTag(u), query, now)
}

func (a *App) logActivity(u *models.User, action, details string) {
	if u == nil {
		return
	}
	now := time.Now().Format("2006-01-02 15:04:05")
	_, _ = a.db.Exec(`
		INSERT INTO activity_logs (user_id, username, action, details, created_at)
		VALUES (?, ?, ?, ?, ?)
	`, u.ID, formatUserTag(u), action, details, now)
}

func (a *App) getCachedTrack(trackID string) string {
	var fileID string
	err := a.db.QueryRow(`SELECT telegram_file_id FROM track_cache WHERE spotify_track_id = ?`, trackID).Scan(&fileID)
	if err != nil {
		return ""
	}
	return fileID
}

func (a *App) saveCachedTrack(trackID, title, artist, fileID string) {
	_, _ = a.db.Exec(`
		INSERT OR REPLACE INTO track_cache (spotify_track_id, title, artist, telegram_file_id)
		VALUES (?, ?, ?, ?)
	`, trackID, title, artist, fileID)
}

func (a *App) loadSpotifyTokenFromDisk() {
	data, err := os.ReadFile(a.cfg.SpotifyCachePath)
	if err != nil {
		return
	}
	var tok SpotifyToken
	if err := json.Unmarshal(data, &tok); err == nil && tok.AccessToken != "" {
		a.mu.Lock()
		a.spotifyToken = &tok
		a.mu.Unlock()
	}
}

func (a *App) saveSpotifyTokenToDisk(tok *SpotifyToken) {
	if tok == nil {
		return
	}
	data, err := json.MarshalIndent(tok, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(a.cfg.SpotifyCachePath, data, 0o600)
}

func (a *App) getAuthorizeURL() string {
	q := url.Values{}
	q.Set("client_id", a.cfg.SpotifyClientID)
	q.Set("response_type", "code")
	q.Set("redirect_uri", a.cfg.SpotifyRedirectURI)
	q.Set("scope", "playlist-read-private user-library-read")
	return "https://accounts.spotify.com/authorize?" + q.Encode()
}

func (a *App) exchangeCodeForToken(ctx context.Context, code string) (*SpotifyToken, error) {
	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", code)
	form.Set("redirect_uri", a.cfg.SpotifyRedirectURI)

	return a.requestToken(ctx, form)
}

func (a *App) refreshSpotifyToken(ctx context.Context, refreshTok string) (*SpotifyToken, error) {
	a.refreshMu.Lock()
	defer a.refreshMu.Unlock()

	a.mu.RLock()
	cur := a.spotifyToken
	a.mu.RUnlock()
	if cur != nil && cur.AccessToken != "" && cur.ExpiresAt > 0 && time.Now().Unix() < cur.ExpiresAt-60 {
		return cur, nil
	}

	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", refreshTok)

	tok, err := a.requestToken(ctx, form)
	if err != nil {
		return nil, err
	}
	if tok.RefreshToken == "" {
		tok.RefreshToken = refreshTok
	}
	a.saveSpotifyTokenToDisk(tok)
	return tok, nil
}

func (a *App) requestToken(ctx context.Context, form url.Values) (*SpotifyToken, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://accounts.spotify.com/api/token", strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	basic := base64.StdEncoding.EncodeToString([]byte(a.cfg.SpotifyClientID + ":" + a.cfg.SpotifyClientSec))
	req.Header.Set("Authorization", "Basic "+basic)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("spotify token status %d: %s", resp.StatusCode, string(body))
	}

	var tok SpotifyToken
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return nil, err
	}
	if tok.ExpiresIn > 0 {
		tok.ExpiresAt = time.Now().Unix() + tok.ExpiresIn
	}

	a.mu.Lock()
	if tok.RefreshToken == "" && a.spotifyToken != nil {
		tok.RefreshToken = a.spotifyToken.RefreshToken
	}
	a.spotifyToken = &tok
	a.mu.Unlock()
	a.saveSpotifyTokenToDisk(&tok)

	return &tok, nil
}

func (a *App) getValidAccessToken(ctx context.Context) (string, error) {
	a.mu.RLock()
	tok := a.spotifyToken
	a.mu.RUnlock()

	if tok == nil || tok.AccessToken == "" {
		return "", errors.New("нет токена Spotify")
	}

	if tok.ExpiresAt > 0 && time.Now().Unix() >= tok.ExpiresAt-60 && tok.RefreshToken != "" {
		refreshed, err := a.refreshSpotifyToken(ctx, tok.RefreshToken)
		if err != nil {
			return "", err
		}
		return refreshed.AccessToken, nil
	}
	return tok.AccessToken, nil
}

func (a *App) spotifyGetJSON(ctx context.Context, endpoint string, out any) error {
	token, err := a.getValidAccessToken(ctx)
	if err != nil {
		return err
	}

	fullURL := endpoint
	if !strings.HasPrefix(endpoint, "http") {
		fullURL = "https://api.spotify.com/v1" + endpoint
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fullURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("spotify api %d: %s", resp.StatusCode, string(body))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (a *App) searchSpotifyTracks(ctx context.Context, query string, limit int) ([]SpotifyTrack, error) {
	q := url.Values{}
	q.Set("q", query)
	q.Set("type", "track")
	q.Set("limit", strconv.Itoa(limit))

	var res struct {
		Tracks struct {
			Items []SpotifyTrack `json:"items"`
		} `json:"tracks"`
	}
	if err := a.spotifyGetJSON(ctx, "/search?"+q.Encode(), &res); err != nil {
		return nil, err
	}
	var out []SpotifyTrack
	for _, t := range res.Tracks.Items {
		if t.ID != "" {
			out = append(out, t)
		}
	}
	return out, nil
}

func (a *App) fetchUserPlaylists(ctx context.Context) ([]SpotifyPlaylist, error) {
	var res struct {
		Items []SpotifyPlaylist `json:"items"`
	}
	if err := a.spotifyGetJSON(ctx, "/me/playlists?limit=20", &res); err != nil {
		return nil, err
	}
	return res.Items, nil
}

func (a *App) fetchPlaylistTracks(ctx context.Context, playlistID string) ([]SpotifyTrack, error) {
	var tracks []SpotifyTrack
	offset := 0
	for {
		endpoint := fmt.Sprintf("/playlists/%s/tracks?limit=50&offset=%d", url.PathEscape(playlistID), offset)
		var res struct {
			Items []struct {
				Track *SpotifyTrack `json:"track"`
			} `json:"items"`
			Next *string `json:"next"`
		}
		if err := a.spotifyGetJSON(ctx, endpoint, &res); err != nil {
			return nil, err
		}
		if len(res.Items) == 0 {
			break
		}
		for _, it := range res.Items {
			if it.Track != nil && it.Track.ID != "" {
				tracks = append(tracks, *it.Track)
			}
		}
		if res.Next == nil || *res.Next == "" {
			break
		}
		offset += 50
	}
	return tracks, nil
}

func (a *App) fetchLikedTracks(ctx context.Context) ([]SpotifyTrack, error) {
	var tracks []SpotifyTrack
	offset := 0
	for {
		endpoint := fmt.Sprintf("/me/tracks?limit=50&offset=%d", offset)
		var res struct {
			Items []struct {
				Track *SpotifyTrack `json:"track"`
			} `json:"items"`
			Next *string `json:"next"`
		}
		if err := a.spotifyGetJSON(ctx, endpoint, &res); err != nil {
			return nil, err
		}
		if len(res.Items) == 0 {
			break
		}
		for _, it := range res.Items {
			if it.Track != nil && it.Track.ID != "" {
				tracks = append(tracks, *it.Track)
			}
		}
		if res.Next == nil || *res.Next == "" {
			break
		}
		offset += 50
	}
	return tracks, nil
}

var unsafeCharsRe = regexp.MustCompile(`[\\/*?:"<>|]`)

func safeFilename(name string) string {
	cleaned := unsafeCharsRe.ReplaceAllString(name, "_")
	cleaned = strings.TrimSpace(cleaned)
	runes := []rune(cleaned)
	if len(runes) > 80 {
		cleaned = string(runes[:80])
	}
	if cleaned == "" {
		return "track"
	}
	return cleaned
}

func calcTotalPercent(completedBefore int, trackFraction float64, total int) int {
	if total <= 0 {
		return 100
	}
	if trackFraction < 0 {
		trackFraction = 0
	}
	if trackFraction > 1 {
		trackFraction = 1
	}
	pct := int(((float64(completedBefore) + trackFraction) / float64(total)) * 100)
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

func (a *App) downloadTrackMP3(ctx context.Context, query, workDir string) (string, error) {
	args := []string{
		"--no-playlist",
		"--default-search", "ytsearch1",
		"-f", "bestaudio[ext=m4a]/bestaudio/ba*/b*/best",
		"-x",
		"--audio-format", "mp3",
		"--audio-quality", "192K",
		"--concurrent-fragments", "4",
		"--socket-timeout", "25",
		"--retries", "2",
		"--no-warnings",
		"-o", filepath.Join(workDir, "raw.%(ext)s"),
	}

	if a.cfg.CookiesFilePath != "" {
		if _, err := os.Stat(a.cfg.CookiesFilePath); err == nil {
			args = append(args, "--cookies", a.cfg.CookiesFilePath)
		}
	}
	args = append(args, query)

	cmd := exec.CommandContext(ctx, "yt-dlp", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("yt-dlp error: %w (%s)", err, strings.TrimSpace(string(out)))
	}

	matches, err := filepath.Glob(filepath.Join(workDir, "*.mp3"))
	if err != nil || len(matches) == 0 {
		return "", errors.New("MP3-файл не найден после конвертации")
	}
	return matches[0], nil
}

func (a *App) attachCoverAndTags(ctx context.Context, srcMP3, dstMP3, title, artist, coverURL string) error {
	var coverPath string
	if coverURL != "" {
		if data, err := a.fetchBytes(ctx, coverURL); err == nil && len(data) > 0 {
			coverPath = filepath.Join(filepath.Dir(srcMP3), "cover.jpg")
			_ = os.WriteFile(coverPath, data, 0o600)
		}
	}

	args := []string{"-y", "-i", srcMP3}
	if coverPath != "" {
		args = append(args, "-i", coverPath, "-map", "0:a", "-map", "1:v", "-c:v", "mjpeg", "-disposition:v:0", "attached_pic")
	} else {
		args = append(args, "-map", "0:a")
	}
	args = append(args,
		"-c:a", "copy",
		"-metadata", "title="+title,
		"-metadata", "artist="+artist,
		dstMP3,
	)

	cmd := exec.CommandContext(ctx, "ffmpeg", args...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("ffmpeg metadata error: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (a *App) fetchBytes(ctx context.Context, rawURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http %d", resp.StatusCode)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024))
}

func artistsString(artists []SpotifyArtist) string {
	if len(artists) == 0 {
		return "Unknown Artist"
	}
	names := make([]string, 0, len(artists))
	for _, ar := range artists {
		if strings.TrimSpace(ar.Name) != "" {
			names = append(names, ar.Name)
		}
	}
	if len(names) == 0 {
		return "Unknown Artist"
	}
	return strings.Join(names, ", ")
}

func coverURLFromTrack(t SpotifyTrack) string {
	if len(t.Album.Images) > 0 {
		return t.Album.Images[0].URL
	}
	return ""
}

func (a *App) setUserTrackList(userID int64, key string, tracks []SpotifyTrack) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.userTrackLists[userID] == nil {
		a.userTrackLists[userID] = make(map[string][]SpotifyTrack)
	}
	a.userTrackLists[userID][key] = tracks
}

func (a *App) getUserTrackList(userID int64, key string) []SpotifyTrack {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.userTrackLists[userID] == nil {
		return nil
	}
	return a.userTrackLists[userID][key]
}

func (a *App) setPlaylistKey(userID int64, key, playlistID string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.playlistIDByKey[userID] == nil {
		a.playlistIDByKey[userID] = make(map[string]string)
	}
	a.playlistIDByKey[userID][key] = playlistID
}

func (a *App) getPlaylistIDByKey(userID int64, key string) string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	if a.playlistIDByKey[userID] == nil {
		return ""
	}
	return a.playlistIDByKey[userID][key]
}

func cancelKeyboard() *models.InlineKeyboardMarkup {
	return &models.InlineKeyboardMarkup{
		InlineKeyboard: [][]models.InlineKeyboardButton{
			{{Text: "❌ Отменить", CallbackData: "cancel_job"}},
		},
	}
}

func (a *App) startKeyboard(u *models.User) *models.InlineKeyboardMarkup {
	rows := [][]models.InlineKeyboardButton{
		{{Text: "🎧 Войти через Spotify", CallbackData: "auth:spotify"}},
		{{Text: "🔓 Зайти без Spotify", CallbackData: "auth:no_spotify"}},
	}
	if a.isAllowed(u) {
		rows = append(rows,
			[]models.InlineKeyboardButton{{Text: "🔎 Поиск трека", CallbackData: "menu:search"}},
			[]models.InlineKeyboardButton{{Text: "📂 Плейлисты", CallbackData: "menu:playlists"}},
			[]models.InlineKeyboardButton{{Text: "❤️ Любимые треки", CallbackData: "liked_tracks"}},
		)
	}
	return &models.InlineKeyboardMarkup{InlineKeyboard: rows}
}

func buildTracksKeyboard(tracks []SpotifyTrack, sourceKey string, page int, includeAll bool) *models.InlineKeyboardMarkup {
	total := len(tracks)
	start := page * tracksPerPage
	if start < 0 {
		start = 0
	}
	end := start + tracksPerPage
	if end > total {
		end = total
	}

	var rows [][]models.InlineKeyboardButton
	for idx := start; idx < end; idx++ {
		tr := tracks[idx]
		if tr.ID == "" {
			continue
		}
		label := fmt.Sprintf("%d. %s — %s", idx+1, artistsString(tr.Artists), tr.Name)
		runes := []rune(label)
		if len(runes) > 62 {
			label = string(runes[:62])
		}
		cbData := fmt.Sprintf("tr:%s:%d", sourceKey, idx)
		if len(cbData) <= 64 {
			rows = append(rows, []models.InlineKeyboardButton{
				{Text: label, CallbackData: cbData},
			})
		}
	}

	var nav []models.InlineKeyboardButton
	if page > 0 {
		cbPrev := fmt.Sprintf("pg:%s:%d", sourceKey, page-1)
		if len(cbPrev) <= 64 {
			nav = append(nav, models.InlineKeyboardButton{
				Text:         "◀️ Назад",
				CallbackData: cbPrev,
			})
		}
	}
	if end < total {
		cbNext := fmt.Sprintf("pg:%s:%d", sourceKey, page+1)
		if len(cbNext) <= 64 {
			nav = append(nav, models.InlineKeyboardButton{
				Text:         "Вперёд ▶️",
				CallbackData: cbNext,
			})
		}
	}
	if len(nav) > 0 {
		rows = append(rows, nav)
	}

	if includeAll && total > 1 {
		cbAll := "all:" + sourceKey
		if len(cbAll) <= 64 {
			rows = append(rows, []models.InlineKeyboardButton{
				{Text: fmt.Sprintf("📥 Скачать все (%d)", total), CallbackData: cbAll},
			})
		}
	}

	return &models.InlineKeyboardMarkup{InlineKeyboard: rows}
}

func (a *App) sendLoginPrompt(ctx context.Context, chatID int64) {
	authURL := a.getAuthorizeURL()
	msg := fmt.Sprintf(
		"1. Перейди по ссылке и подтверди вход в Spotify:\n%s\n\n"+
			"2. После редиректа скопируй полную ссылку из адресной строки "+
			"(начинается с %s?code=...) и пришли её сюда.",
		authURL, a.cfg.SpotifyRedirectURI,
	)
	a.sendText(ctx, chatID, msg)
}

func (a *App) handleSpotifyCallbackURL(ctx context.Context, msg *models.Message, rawURL string) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		a.sendText(ctx, msg.Chat.ID, "❌ Некорректная ссылка, попробуй /login заново.")
		return
	}
	code := strings.TrimSpace(parsed.Query().Get("code"))
	if code == "" {
		a.sendText(ctx, msg.Chat.ID, "❌ В ссылке нет параметра code, попробуй /login заново.")
		return
	}
	tok, err := a.exchangeCodeForToken(ctx, code)
	if err != nil || tok == nil || tok.AccessToken == "" {
		a.sendText(ctx, msg.Chat.ID, "❌ Не удалось получить токен, попробуй /login заново.")
		return
	}
	a.logActivity(msg.From, "spotify_linked", "Сохранил токен Spotify")
	a.sendText(ctx, msg.Chat.ID, "✅ Spotify успешно привязан! Жми /playlists")
}

func (a *App) showPlaylists(ctx context.Context, chatID int64, u *models.User) {
	if _, err := a.getValidAccessToken(ctx); err != nil {
		a.sendText(ctx, chatID, "Сначала войди в аккаунт через /login")
		return
	}
	playlists, err := a.fetchUserPlaylists(ctx)
	if err != nil {
		a.sendText(ctx, chatID, "Ошибка загрузки плейлистов: "+err.Error())
		return
	}

	var ownerID int64 = chatID
	if u != nil {
		ownerID = u.ID
	}

	buttons := [][]models.InlineKeyboardButton{
		{{Text: "❤️ Любимые треки (Liked Songs)", CallbackData: "liked_tracks"}},
	}
	for _, pl := range playlists {
		if pl.ID == "" {
			continue
		}
		key := "pk_" + shortKey(pl.ID)
		a.setPlaylistKey(ownerID, key, pl.ID)
		title := pl.Name
		if strings.TrimSpace(title) == "" {
			title = pl.ID
		}
		buttons = append(buttons, []models.InlineKeyboardButton{
			{Text: title, CallbackData: "pl:" + key},
		})
	}

	_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
		ChatID:      chatID,
		Text:        "Выбери раздел или плейлист:",
		ReplyMarkup: &models.InlineKeyboardMarkup{InlineKeyboard: buttons},
	})
}

func (a *App) runSearch(ctx context.Context, msg *models.Message, query string) {
	a.logSearchQuery(msg.From, query)
	a.logActivity(msg.From, "search", query)

	if _, err := a.getValidAccessToken(ctx); err != nil {
		a.sendText(ctx, msg.Chat.ID, "Сначала войди в аккаунт через /login")
		return
	}

	tracks, err := a.searchSpotifyTracks(ctx, query, 6)
	if err != nil {
		a.sendText(ctx, msg.Chat.ID, "Ошибка поиска: "+err.Error())
		return
	}
	if len(tracks) == 0 {
		a.sendText(ctx, msg.Chat.ID, "По запросу ничего не найдено.")
		return
	}

	var buttons [][]models.InlineKeyboardButton
	a.mu.Lock()
	for _, tr := range tracks {
		a.searchedTracks[tr.ID] = tr
		label := fmt.Sprintf("%s — %s", artistsString(tr.Artists), tr.Name)
		runes := []rune(label)
		if len(runes) > 60 {
			label = string(runes[:60])
		}
		cbData := "tr_id:" + tr.ID
		if len(cbData) <= 64 {
			buttons = append(buttons, []models.InlineKeyboardButton{
				{Text: label, CallbackData: cbData},
			})
		}
	}
	a.mu.Unlock()

	_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
		ChatID:      msg.Chat.ID,
		Text:        fmt.Sprintf("Результаты по запросу «%s»:", query),
		ReplyMarkup: &models.InlineKeyboardMarkup{InlineKeyboard: buttons},
	})
}

func (a *App) processQueue(parentCtx context.Context, chatID, userID int64, items []SpotifyTrack, header string) {
	a.mu.Lock()
	if existing, ok := a.activeJobs[userID]; ok {
		select {
		case <-existing.Done:
		default:
			a.mu.Unlock()
			a.sendText(parentCtx, chatID, "У тебя уже идёт загрузка. Дождись конца или нажми «Отменить».")
			return
		}
	}
	jobCtx, cancel := context.WithCancel(parentCtx)
	job := &UserJob{
		Cancel: cancel,
		Done:   make(chan struct{}),
	}
	a.activeJobs[userID] = job
	a.mu.Unlock()

	defer func() {
		cancel()
		close(job.Done)
		a.mu.Lock()
		if a.activeJobs[userID] == job {
			delete(a.activeJobs, userID)
		}
		a.mu.Unlock()
	}()

	total := len(items)
	statusMsg, err := a.bot.SendMessage(jobCtx, &tgbot.SendMessageParams{
		ChatID:      chatID,
		Text:        fmt.Sprintf("%s\nПрогресс: 0%% (0/%d)", header, total),
		ReplyMarkup: cancelKeyboard(),
	})
	if err != nil || statusMsg == nil {
		return
	}

	lastEdit := time.Now().Add(-10 * time.Second)
	lastPct := -1

	updateStatus := func(pct, doneCount int, currentTrack string, force bool) {
		if jobCtx.Err() != nil {
			return
		}
		now := time.Now()
		if !force && pct == lastPct && now.Sub(lastEdit) < 2*time.Second {
			return
		}
		if !force && now.Sub(lastEdit) < 1300*time.Millisecond {
			return
		}
		line := ""
		if currentTrack != "" {
			line = "\nСейчас: " + currentTrack
		}
		_, _ = a.bot.EditMessageText(jobCtx, &tgbot.EditMessageTextParams{
			ChatID:      chatID,
			MessageID:   statusMsg.ID,
			Text:        fmt.Sprintf("%s\nПрогресс: %d%% (%d/%d)%s", header, pct, doneCount, total, line),
			ReplyMarkup: cancelKeyboard(),
		})
		lastEdit = now
		lastPct = pct
	}

	for idx, tr := range items {
		doneBefore := idx
		if jobCtx.Err() != nil {
			pctCancel := calcTotalPercent(doneBefore, 0, total)
			_, _ = a.bot.EditMessageText(context.Background(), &tgbot.EditMessageTextParams{
				ChatID:    chatID,
				MessageID: statusMsg.ID,
				Text:      fmt.Sprintf("🛑 Отменено на %d%% (%d/%d треков).", pctCancel, doneBefore, total),
			})
			return
		}

		title := tr.Name
		if title == "" {
			title = "Unknown"
		}
		artist := artistsString(tr.Artists)
		currentLabel := fmt.Sprintf("%s — %s", artist, title)

		updateStatus(calcTotalPercent(doneBefore, 0, total), doneBefore, currentLabel, false)

		if cachedFileID := a.getCachedTrack(tr.ID); cachedFileID != "" {
			if sent := a.sendAudioByFileID(jobCtx, chatID, cachedFileID, title, artist); sent {
				updateStatus(calcTotalPercent(doneBefore+1, 0, total), doneBefore+1, currentLabel, false)
				continue
			}
		}

		tmpDir, err := os.MkdirTemp(a.cfg.DownloadDir, "job_*")
		if err != nil {
			continue
		}

		updateStatus(calcTotalPercent(doneBefore, 0.2, total), doneBefore, currentLabel, false)
		rawMP3, err := a.downloadTrackMP3(jobCtx, currentLabel, tmpDir)
		if err != nil {
			_ = os.RemoveAll(tmpDir)
			if jobCtx.Err() == nil {
				a.sendText(context.Background(), chatID, "❌ Не удалось скачать: "+currentLabel)
			}
			continue
		}

		updateStatus(calcTotalPercent(doneBefore, 0.75, total), doneBefore, currentLabel, false)
		finalMP3 := filepath.Join(tmpDir, safeFilename(currentLabel)+".mp3")
		if err := a.attachCoverAndTags(jobCtx, rawMP3, finalMP3, title, artist, coverURLFromTrack(tr)); err != nil {
			finalMP3 = rawMP3
		}

		updateStatus(calcTotalPercent(doneBefore, 0.9, total), doneBefore, currentLabel, false)
		fileID, ok := a.sendAudioFileWithRetry(jobCtx, chatID, finalMP3, title, artist, 3)
		_ = os.RemoveAll(tmpDir)

		if !ok {
			if jobCtx.Err() == nil {
				a.sendText(context.Background(), chatID, "❌ Не удалось отправить: "+currentLabel)
			}
			continue
		}

		if fileID != "" {
			a.saveCachedTrack(tr.ID, title, artist, fileID)
		}
		updateStatus(calcTotalPercent(doneBefore+1, 0, total), doneBefore+1, currentLabel, false)
	}

	if jobCtx.Err() != nil {
		pctCancel := calcTotalPercent(total, 0, total)
		_, _ = a.bot.EditMessageText(context.Background(), &tgbot.EditMessageTextParams{
			ChatID:    chatID,
			MessageID: statusMsg.ID,
			Text:      fmt.Sprintf("🛑 Отменено на %d%%.", pctCancel),
		})
		return
	}

	_, _ = a.bot.EditMessageText(context.Background(), &tgbot.EditMessageTextParams{
		ChatID:    chatID,
		MessageID: statusMsg.ID,
		Text:      fmt.Sprintf("✅ Готово! Прогресс: 100%% (%d/%d).", total, total),
	})
}

func (a *App) sendAudioByFileID(ctx context.Context, chatID int64, fileID, title, artist string) bool {
	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return false
		}
		_, err := a.bot.SendAudio(ctx, &tgbot.SendAudioParams{
			ChatID:    chatID,
			Audio:     &models.InputFileString{Data: fileID},
			Title:     title,
			Performer: artist,
		})
		if err == nil {
			return true
		}
		time.Sleep(time.Duration(2*(attempt+1)) * time.Second)
	}
	return false
}

func (a *App) sendAudioFileWithRetry(ctx context.Context, chatID int64, mp3Path, title, artist string, retries int) (string, bool) {
	for attempt := 0; attempt < retries; attempt++ {
		if ctx.Err() != nil {
			return "", false
		}
		data, err := os.ReadFile(mp3Path)
		if err != nil {
			return "", false
		}
		res, err := a.bot.SendAudio(ctx, &tgbot.SendAudioParams{
			ChatID: chatID,
			Audio: &models.InputFileUpload{
				Filename: filepath.Base(mp3Path),
				Data:     bytes.NewReader(data),
			},
			Title:     title,
			Performer: artist,
		})
		if err == nil && res != nil && res.Audio != nil {
			return res.Audio.FileID, true
		}
		time.Sleep(time.Duration(2*(attempt+1)) * time.Second)
	}
	return "", false
}

func (a *App) sendText(ctx context.Context, chatID int64, text string) {
	_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
		ChatID: chatID,
		Text:   text,
	})
}

func (a *App) handleUpdate(ctx context.Context, b *tgbot.Bot, update *models.Update) {
	if update.CallbackQuery != nil {
		a.handleCallback(ctx, update.CallbackQuery)
		return
	}
	if update.Message != nil {
		a.handleMessage(ctx, update.Message)
	}
}

func (a *App) handleMessage(ctx context.Context, msg *models.Message) {
	u := msg.From
	text := strings.TrimSpace(msg.Text)

	if strings.HasPrefix(text, "http://127.0.0.1:8888/callback") || strings.HasPrefix(text, a.cfg.SpotifyRedirectURI) {
		a.handleSpotifyCallbackURL(ctx, msg, text)
		return
	}

	if strings.HasPrefix(text, "/") {
		cmd := strings.Fields(text)[0]
		cmd = strings.Split(cmd, "@")[0]

		switch cmd {
		case "/start":
			a.logUserVisit(u)
			a.logActivity(u, "start", "Открыл меню")
			body := "Привет! Выбери способ входа или действие:\n" +
				"• 🎧 Войти через Spotify — привязать свой аккаунт Spotify\n" +
				"• 🔓 Зайти без Spotify — пользоваться через Spotify владельца (если доступ открыт)\n\n" +
				"Когда доступ открыт:\n" +
				"• 🔎 Поиск трека — найти и скачать песню\n" +
				"• /playlists — открыть плейлисты и любимые треки"
			_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
				ChatID:      msg.Chat.ID,
				Text:        body,
				ReplyMarkup: a.startKeyboard(u),
			})

		case "/login":
			a.logUserVisit(u)
			a.logActivity(u, "login", "Вызвал /login")
			a.sendLoginPrompt(ctx, msg.Chat.ID)

		case "/playlists":
			a.logUserVisit(u)
			if !a.isAllowed(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ У тебя нет доступа к этому боту.")
				return
			}
			a.logActivity(u, "view_playlists", "Открыл /playlists")
			a.showPlaylists(ctx, msg.Chat.ID, u)

		case "/search":
			a.logUserVisit(u)
			if !a.isAllowed(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ У тебя нет доступа к этому боту.")
				return
			}
			parts := strings.SplitN(text, " ", 2)
			if len(parts) < 2 || strings.TrimSpace(parts[1]) == "" {
				if u != nil {
					a.mu.Lock()
					a.waitingSearchInput[u.ID] = true
					a.mu.Unlock()
				}
				a.sendText(ctx, msg.Chat.ID, "🔎 Напиши название трека или исполнителя:")
				return
			}
			a.runSearch(ctx, msg, strings.TrimSpace(parts[1]))

		case "/allow":
			if !a.isAdmin(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ Это приватный бот.")
				return
			}
			parts := strings.Fields(text)
			if len(parts) < 2 {
				a.sendText(ctx, msg.Chat.ID, "Использование: /allow @username")
				return
			}
			clean := a.addAllowedUser(parts[1], u.ID)
			a.sendText(ctx, msg.Chat.ID, fmt.Sprintf("✅ Пользователь @%s добавлен в список разрешённых.", clean))

		case "/revoke":
			if !a.isAdmin(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ Это приватный бот.")
				return
			}
			parts := strings.Fields(text)
			if len(parts) < 2 {
				a.sendText(ctx, msg.Chat.ID, "Использование: /revoke @username")
				return
			}
			ok, clean := a.removeAllowedUser(parts[1])
			if ok {
				a.sendText(ctx, msg.Chat.ID, fmt.Sprintf("🚫 Доступ для @%s закрыт.", clean))
			} else {
				a.sendText(ctx, msg.Chat.ID, fmt.Sprintf("Пользователь @%s не найден.", clean))
			}

		case "/users":
			if !a.isAdmin(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ Это приватный бот.")
				return
			}
			users := a.listAllowedUsers()
			if len(users) == 0 {
				a.sendText(ctx, msg.Chat.ID, "Список разрешённых пользователей пуст.")
				return
			}
			var sb strings.Builder
			sb.WriteString("👥 Разрешённые пользователи:\n")
			for _, un := range users {
				sb.WriteString("• @" + un + "\n")
			}
			a.sendText(ctx, msg.Chat.ID, sb.String())

		case "/who", "/visitors":
			if !a.isAdmin(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ Это приватный бот.")
				return
			}
			rows, err := a.db.Query(`SELECT user_id, username, full_name, last_seen, visit_count FROM bot_visits ORDER BY last_seen DESC LIMIT 20`)
			if err != nil {
				a.sendText(ctx, msg.Chat.ID, "Ошибка чтения визитов.")
				return
			}
			defer rows.Close()
			lines := []string{"👀 Кто заходил в бота (последние 20):"}
			for rows.Next() {
				var uid int64
				var uname, fname, lastSeen string
				var cnt int
				if rows.Scan(&uid, &uname, &fname, &lastSeen, &cnt) == nil {
					lines = append(lines, fmt.Sprintf("• %s (%s, ID %d) — заходов: %d, последний: %s", uname, fname, uid, cnt, lastSeen))
				}
			}
			if len(lines) == 1 {
				a.sendText(ctx, msg.Chat.ID, "Пока никто не заходил.")
				return
			}
			a.sendText(ctx, msg.Chat.ID, strings.Join(lines, "\n"))

		case "/searches":
			if !a.isAdmin(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ Это приватный бот.")
				return
			}
			rows, err := a.db.Query(`SELECT username, query, created_at FROM search_logs ORDER BY id DESC LIMIT 25`)
			if err != nil {
				a.sendText(ctx, msg.Chat.ID, "Ошибка чтения истории поиска.")
				return
			}
			defer rows.Close()
			lines := []string{"🔎 Что искали пользователи (последние 25 запросов):"}
			for rows.Next() {
				var uname, q, createdAt string
				if rows.Scan(&uname, &q, &createdAt) == nil {
					lines = append(lines, fmt.Sprintf("• [%s] %s: «%s»", createdAt, uname, q))
				}
			}
			if len(lines) == 1 {
				a.sendText(ctx, msg.Chat.ID, "История поиска пока пуста.")
				return
			}
			a.sendText(ctx, msg.Chat.ID, strings.Join(lines, "\n"))

		case "/history":
			if !a.isAdmin(u) {
				a.sendText(ctx, msg.Chat.ID, "⛔ Это приватный бот.")
				return
			}
			rows, err := a.db.Query(`SELECT username, action, details, created_at FROM activity_logs ORDER BY id DESC LIMIT 30`)
			if err != nil {
				a.sendText(ctx, msg.Chat.ID, "Ошибка чтения истории действий.")
				return
			}
			defer rows.Close()
			lines := []string{"📜 История действий (последние 30):"}
			for rows.Next() {
				var uname, act, det, createdAt string
				if rows.Scan(&uname, &act, &det, &createdAt) == nil {
					lines = append(lines, fmt.Sprintf("• [%s] %s — %s: %s", createdAt, uname, act, det))
				}
			}
			if len(lines) == 1 {
				a.sendText(ctx, msg.Chat.ID, "История действий пока пуста.")
				return
			}
			a.sendText(ctx, msg.Chat.ID, strings.Join(lines, "\n"))
		}
		return
	}

	if u == nil || text == "" {
		return
	}

	a.mu.Lock()
	waiting := a.waitingSearchInput[u.ID]
	if waiting {
		delete(a.waitingSearchInput, u.ID)
	}
	a.mu.Unlock()

	if !waiting {
		return
	}

	a.logUserVisit(u)
	if !a.isAllowed(u) {
		a.sendText(ctx, msg.Chat.ID, "⛔ У тебя нет доступа к этому боту.")
		return
	}
	a.runSearch(ctx, msg, text)
}

func (a *App) handleCallback(ctx context.Context, cb *models.CallbackQuery) {
	u := &cb.From
	data := cb.Data

	var chatID int64
	if cb.Message.Message != nil {
		chatID = cb.Message.Message.Chat.ID
	}

	if data == "cancel_job" {
		a.mu.RLock()
		job := a.activeJobs[u.ID]
		a.mu.RUnlock()
		if job == nil {
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{
				CallbackQueryID: cb.ID,
				Text:            "Активной загрузки нет.",
			})
			return
		}
		job.Cancel()
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{
			CallbackQueryID: cb.ID,
			Text:            "Отменяю...",
		})
		return
	}

	if chatID == 0 {
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		return
	}

	switch {
	case data == "auth:spotify":
		a.logUserVisit(u)
		a.logActivity(u, "auth_spotify_prompt", "Нажал Войти через Spotify")
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		a.sendLoginPrompt(ctx, chatID)

	case data == "auth:no_spotify":
		a.logUserVisit(u)
		if !a.isAllowed(u) {
			a.logActivity(u, "denied", "Попытка войти без доступа")
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{
				CallbackQueryID: cb.ID,
				Text:            "⛔ Нет доступа",
				ShowAlert:       true,
			})
			a.sendText(ctx, chatID, "⛔ Доступ к этому режиму пока не открыт.")
			return
		}
		if _, err := a.getValidAccessToken(ctx); err != nil {
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
			a.sendText(ctx, chatID, "⚠️ Активная сессия Spotify пока не настроена.")
			return
		}
		a.logActivity(u, "auth_no_spotify", "Вошёл через общий Spotify")
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{
			CallbackQueryID: cb.ID,
			Text:            "Вход выполнен!",
		})
		_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
			ChatID:      chatID,
			Text:        "✅ Вход без личного Spotify выполнен.\nЖми 🔎 Поиск трека или /playlists!",
			ReplyMarkup: a.startKeyboard(u),
		})

	case data == "menu:search":
		a.logUserVisit(u)
		if !a.isAllowed(u) {
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID, Text: "⛔ Нет доступа", ShowAlert: true})
			return
		}
		a.mu.Lock()
		a.waitingSearchInput[u.ID] = true
		a.mu.Unlock()
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		a.sendText(ctx, chatID, "🔎 Напиши название трека или исполнителя следующим сообщением:")

	case data == "menu:playlists":
		a.logUserVisit(u)
		if !a.isAllowed(u) {
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID, Text: "⛔ Нет доступа", ShowAlert: true})
			return
		}
		a.logActivity(u, "view_playlists", "Открыл плейлисты кнопкой")
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		a.showPlaylists(ctx, chatID, u)

	case data == "liked_tracks":
		a.logUserVisit(u)
		if !a.isAllowed(u) {
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID, Text: "⛔ Нет доступа", ShowAlert: true})
			return
		}
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		a.logActivity(u, "view_liked", "Любимые треки")
		tracks, err := a.fetchLikedTracks(ctx)
		if err != nil {
			a.sendText(ctx, chatID, "Не удалось получить любимые треки: "+err.Error())
			return
		}
		if len(tracks) == 0 {
			a.sendText(ctx, chatID, "Любимые треки пусты.")
			return
		}
		sourceKey := "liked"
		a.setUserTrackList(u.ID, sourceKey, tracks)
		_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
			ChatID:      chatID,
			Text:        fmt.Sprintf("❤️ Любимые треки (%d):", len(tracks)),
			ReplyMarkup: buildTracksKeyboard(tracks, sourceKey, 0, true),
		})

	case strings.HasPrefix(data, "pl:"):
		a.logUserVisit(u)
		if !a.isAllowed(u) {
			_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID, Text: "⛔ Нет доступа", ShowAlert: true})
			return
		}
		key := strings.TrimPrefix(data, "pl:")
		plID := a.getPlaylistIDByKey(u.ID, key)
		if plID == "" {
			plID = key
		}
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		a.logActivity(u, "view_playlist", plID)
		tracks, err := a.fetchPlaylistTracks(ctx, plID)
		if err != nil {
			if strings.Contains(err.Error(), "403") {
				a.sendText(ctx, chatID, "⚠️ Не удалось загрузить треки плейлиста: Spotify вернул 403 Forbidden (часто встречается для чужих/редакционных плейлистов в Development mode). Попробуй «Любимые треки» или поиск.")
				return
			}
			a.sendText(ctx, chatID, "Не удалось загрузить треки плейлиста: "+err.Error())
			return
		}
		if len(tracks) == 0 {
			a.sendText(ctx, chatID, "В плейлисте нет треков.")
			return
		}
		sourceKey := "pl_" + shortKey(plID)
		a.setUserTrackList(u.ID, sourceKey, tracks)
		_, _ = a.bot.SendMessage(ctx, &tgbot.SendMessageParams{
			ChatID:      chatID,
			Text:        fmt.Sprintf("📂 Треков в плейлисте: %d", len(tracks)),
			ReplyMarkup: buildTracksKeyboard(tracks, sourceKey, 0, true),
		})

	case strings.HasPrefix(data, "pg:"):
		parts := strings.Split(data, ":")
		if len(parts) == 3 {
			sourceKey := parts[1]
			page, err := strconv.Atoi(parts[2])
			if err == nil && page >= 0 && cb.Message.Message != nil {
				tracks := a.getUserTrackList(u.ID, sourceKey)
				if len(tracks) > 0 {
					includeAll := !strings.HasPrefix(sourceKey, "sr_")
					_, _ = a.bot.EditMessageReplyMarkup(ctx, &tgbot.EditMessageReplyMarkupParams{
						ChatID:      cb.Message.Message.Chat.ID,
						MessageID:   cb.Message.Message.ID,
						ReplyMarkup: buildTracksKeyboard(tracks, sourceKey, page, includeAll),
					})
				}
			}
		}
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})

	case strings.HasPrefix(data, "tr:"):
		parts := strings.Split(data, ":")
		if len(parts) == 3 {
			sourceKey := parts[1]
			idx, err := strconv.Atoi(parts[2])
			tracks := a.getUserTrackList(u.ID, sourceKey)
			if err == nil && idx >= 0 && idx < len(tracks) {
				tr := tracks[idx]
				a.logActivity(u, "download_track", fmt.Sprintf("%s — %s", artistsString(tr.Artists), tr.Name))
				_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
				go a.processQueue(context.Background(), chatID, u.ID, []SpotifyTrack{tr}, "🎵 Загрузка трека")
				return
			}
		}
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})

	case strings.HasPrefix(data, "tr_id:"):
		tid := strings.TrimPrefix(data, "tr_id:")
		a.mu.RLock()
		tr, ok := a.searchedTracks[tid]
		a.mu.RUnlock()
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		if ok && tr.ID != "" {
			a.logActivity(u, "download_track", fmt.Sprintf("%s — %s", artistsString(tr.Artists), tr.Name))
			go a.processQueue(context.Background(), chatID, u.ID, []SpotifyTrack{tr}, "🎵 Загрузка трека")
		} else {
			a.sendText(ctx, chatID, "Трек устарел в кэше поиска, повтори поиск.")
		}

	case strings.HasPrefix(data, "all:"):
		sourceKey := strings.TrimPrefix(data, "all:")
		tracks := a.getUserTrackList(u.ID, sourceKey)
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
		if len(tracks) == 0 {
			a.sendText(ctx, chatID, "Список треков не найден.")
			return
		}
		a.logActivity(u, "download_all", fmt.Sprintf("Треков: %d", len(tracks)))
		go a.processQueue(context.Background(), chatID, u.ID, tracks, fmt.Sprintf("📥 Загрузка списка (%d треков)", len(tracks)))

	default:
		_, _ = a.bot.AnswerCallbackQuery(ctx, &tgbot.AnswerCallbackQueryParams{CallbackQueryID: cb.ID})
	}
}
