<?php
header('Access-Control-Allow-Origin: *');
header('Access-Control-Allow-Methods: GET, POST, DELETE, OPTIONS');
header('Access-Control-Allow-Headers: Content-Type');
header('Content-Type: application/json; charset=UTF-8');

if ($_SERVER['REQUEST_METHOD'] === 'OPTIONS') {
    http_response_code(204);
    exit;
}

// ==========================================
// HOSTINGER MYSQL DATABASE DETAILS
// ==========================================
$DB_HOST = 'localhost';
$DB_NAME = 'u993673116_Video';
$DB_USER = 'u993673116_VideoUser';
$DB_PASS = 'Video@321@';

try {
    $pdo = new PDO(
        "mysql:host=$DB_HOST;dbname=$DB_NAME;charset=utf8mb4",
        $DB_USER,
        $DB_PASS,
        [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
    );

    $pdo->exec("CREATE TABLE IF NOT EXISTS media_files (
        id VARCHAR(64) PRIMARY KEY,
        type VARCHAR(16) NOT NULL,
        category VARCHAR(16) NOT NULL DEFAULT 'normal',
        original_name VARCHAR(255) NOT NULL,
        filename VARCHAR(255) NOT NULL,
        mime_type VARCHAR(100) NOT NULL,
        size BIGINT NOT NULL DEFAULT 0,
        file_url TEXT NOT NULL,
        created_at BIGINT NOT NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");

    $pdo->exec("CREATE TABLE IF NOT EXISTS chat_users (
        user_id VARCHAR(64) PRIMARY KEY,
        last_seen BIGINT NOT NULL
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");

    $pdo->exec("CREATE TABLE IF NOT EXISTS chat_messages (
        id INT AUTO_INCREMENT PRIMARY KEY,
        sender_id VARCHAR(64) NOT NULL,
        receiver_id VARCHAR(64) NOT NULL,
        message TEXT NOT NULL,
        created_at BIGINT NOT NULL,
        INDEX idx_pair (sender_id, receiver_id, created_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4");
} catch (Exception $e) {
    http_response_code(500);
    echo json_encode(['status' => 'error', 'message' => 'MySQL connection failed: ' . $e->getMessage()]);
    exit;
}

$uploadsDir = __DIR__ . '/media_uploads';
if (!is_dir($uploadsDir)) {
    mkdir($uploadsDir, 0755, true);
}

$scheme = (!empty($_SERVER['HTTPS']) && $_SERVER['HTTPS'] !== 'off') ? 'https' : 'http';
$baseDir = rtrim(dirname($_SERVER['SCRIPT_NAME']), '/\\');
$baseUrl = $scheme . '://' . $_SERVER['HTTP_HOST'] . $baseDir . '/media_uploads';

$method = $_SERVER['REQUEST_METHOD'];
$action = $_GET['action'] ?? '';

// ==========================================
// CHAT ENDPOINTS (MySQL)
// ==========================================
if ($action === 'register_user' && $method === 'POST') {
    $input = json_decode(file_get_contents('php://input'), true) ?: $_POST;
    $userId = trim($input['userId'] ?? '');
    if (!$userId) {
        http_response_code(400);
        echo json_encode(['status' => 'error', 'message' => 'userId required']);
        exit;
    }
    $now = round(microtime(true) * 1000);
    $stmt = $pdo->prepare('INSERT INTO chat_users (user_id, last_seen) VALUES (?, ?) ON DUPLICATE KEY UPDATE last_seen = VALUES(last_seen)');
    $stmt->execute([$userId, $now]);
    echo json_encode(['status' => 'ok', 'userId' => $userId]);
    exit;
}

if ($action === 'users' && $method === 'GET') {
    $stmt = $pdo->query('SELECT user_id AS userId, last_seen AS lastSeen FROM chat_users ORDER BY last_seen DESC');
    $users = $stmt->fetchAll(PDO::FETCH_ASSOC);
    echo json_encode(['status' => 'ok', 'users' => $users]);
    exit;
}

if ($action === 'send_message' && $method === 'POST') {
    $input = json_decode(file_get_contents('php://input'), true) ?: $_POST;
    $from = trim($input['from'] ?? '');
    $to = trim($input['to'] ?? '');
    $text = trim($input['text'] ?? '');
    if (!$from || !$to || !$text) {
        http_response_code(400);
        echo json_encode(['status' => 'error', 'message' => 'from, to, and text required']);
        exit;
    }
    $now = round(microtime(true) * 1000);
    $stmt = $pdo->prepare('INSERT INTO chat_messages (sender_id, receiver_id, message, created_at) VALUES (?, ?, ?, ?)');
    $stmt->execute([$from, $to, $text, $now]);
    echo json_encode(['status' => 'ok', 'id' => $pdo->lastInsertId(), 'createdAt' => $now]);
    exit;
}

if ($action === 'messages' && $method === 'GET') {
    $u1 = trim($_GET['user1'] ?? '');
    $u2 = trim($_GET['user2'] ?? '');
    if (!$u1 || !$u2) {
        http_response_code(400);
        echo json_encode(['status' => 'error', 'message' => 'user1 and user2 required']);
        exit;
    }
    $stmt = $pdo->prepare('SELECT id, sender_id AS senderId, receiver_id AS receiverId, message AS text, created_at AS createdAt FROM chat_messages WHERE (sender_id = ? AND receiver_id = ?) OR (sender_id = ? AND receiver_id = ?) ORDER BY created_at ASC LIMIT 200');
    $stmt->execute([$u1, $u2, $u2, $u1]);
    $messages = $stmt->fetchAll(PDO::FETCH_ASSOC);
    echo json_encode(['status' => 'ok', 'messages' => $messages]);
    exit;
}

// ==========================================
// PHOTOS & VIDEOS ENDPOINTS (MySQL + Disk)
// ==========================================
if ($method === 'GET') {
    $type = strtolower($_GET['type'] ?? '');
    $category = strtolower($_GET['category'] ?? '');

    $where = [];
    $params = [];
    if ($type === 'photo' || $type === 'video') {
        $where[] = 'type = ?';
        $params[] = $type;
    }
    if ($category === 'normal' || $category === 'adult') {
        $where[] = 'category = ?';
        $params[] = $category;
    }

    $sql = 'SELECT id, type, category, original_name AS originalName, filename, mime_type AS mimeType, size, file_url AS url, created_at AS createdAt FROM media_files';
    if (!empty($where)) {
        $sql .= ' WHERE ' . implode(' AND ', $where);
    }
    $sql .= ' ORDER BY created_at DESC';

    $stmt = $pdo->prepare($sql);
    $stmt->execute($params);
    $items = $stmt->fetchAll(PDO::FETCH_ASSOC);

    echo json_encode([
        'status' => 'ok',
        'count' => count($items),
        'items' => $items
    ]);
    exit;
}

if ($method === 'DELETE' || ($method === 'POST' && $action === 'delete')) {
    $id = $_GET['id'] ?? ($_POST['id'] ?? '');
    if (!$id) {
        http_response_code(400);
        echo json_encode(['status' => 'error', 'message' => 'Missing id']);
        exit;
    }

    $stmt = $pdo->prepare('SELECT filename FROM media_files WHERE id = ?');
    $stmt->execute([$id]);
    $row = $stmt->fetch(PDO::FETCH_ASSOC);
    if (!$row) {
        http_response_code(404);
        echo json_encode(['status' => 'error', 'message' => 'Media not found']);
        exit;
    }

    $pdo->prepare('DELETE FROM media_files WHERE id = ?')->execute([$id]);
    $filePath = $uploadsDir . '/' . $row['filename'];
    if (file_exists($filePath)) {
        @unlink($filePath);
    }

    echo json_encode(['status' => 'ok', 'deletedId' => $id]);
    exit;
}

if ($method === 'POST') {
    $category = strtolower($_POST['category'] ?? ($_GET['category'] ?? 'normal'));
    $category = ($category === 'adult') ? 'adult' : 'normal';

    $filesToProcess = [];
    foreach ($_FILES as $fileGroup) {
        if (is_array($fileGroup['name'])) {
            $count = count($fileGroup['name']);
            for ($i = 0; $i < $count; $i++) {
                if ($fileGroup['error'][$i] === UPLOAD_ERR_OK) {
                    $filesToProcess[] = [
                        'name' => $fileGroup['name'][$i],
                        'tmp_name' => $fileGroup['tmp_name'][$i],
                        'type' => $fileGroup['type'][$i],
                        'size' => $fileGroup['size'][$i]
                    ];
                }
            }
        } elseif ($fileGroup['error'] === UPLOAD_ERR_OK) {
            $filesToProcess[] = $fileGroup;
        }
    }

    if (empty($filesToProcess)) {
        http_response_code(400);
        echo json_encode(['status' => 'error', 'message' => 'No photo or video uploaded']);
        exit;
    }

    $uploaded = [];
    $insertStmt = $pdo->prepare(
        'INSERT INTO media_files (id, type, category, original_name, filename, mime_type, size, file_url, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)'
    );

    foreach ($filesToProcess as $idx => $f) {
        $ext = strtolower(pathinfo($f['name'], PATHINFO_EXTENSION));
        $filename = time() . '_' . bin2hex(random_bytes(4)) . ($ext ? '.' . $ext : '');
        $dest = $uploadsDir . '/' . $filename;
        if (!move_uploaded_file($f['tmp_name'], $dest)) {
            continue;
        }

        $mime = $f['type'] ?: 'application/octet-stream';
        $type = (strpos($mime, 'video/') === 0) ? 'video' : 'photo';
        $id = 'media_' . round(microtime(true) * 1000) . '_' . $idx;
        $url = $baseUrl . '/' . $filename;
        $now = round(microtime(true) * 1000);

        $insertStmt->execute([$id, $type, $category, $f['name'], $filename, $mime, (int)$f['size'], $url, $now]);

        $uploaded[] = [
            'id' => $id,
            'type' => $type,
            'category' => $category,
            'originalName' => $f['name'],
            'filename' => $filename,
            'mimeType' => $mime,
            'size' => (int)$f['size'],
            'url' => $url,
            'createdAt' => $now
        ];
    }

    http_response_code(201);
    echo json_encode([
        'status' => 'ok',
        'count' => count($uploaded),
        'item' => $uploaded[0] ?? null,
        'items' => $uploaded
    ]);
    exit;
}

http_response_code(405);
echo json_encode(['status' => 'error', 'message' => 'Method not allowed']);
