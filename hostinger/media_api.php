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
// 1. UPDATE THESE WITH YOUR HOSTINGER MYSQL DETAILS
// ==========================================
$DB_HOST = 'localhost';
$DB_NAME = 'YOUR_MYSQL_DATABASE_NAME';
$DB_USER = 'YOUR_MYSQL_USERNAME';
$DB_PASS = 'YOUR_MYSQL_PASSWORD';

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
