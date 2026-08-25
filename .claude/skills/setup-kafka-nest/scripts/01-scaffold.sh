#!/usr/bin/env bash
# Scaffold Nest monorepo: 6 app + 4 lib, bằng Nest CLI.
# Chạy TỪ THƯ MỤC GỐC project (nơi có .claude/). Source được dựng tại chỗ.
#
# Đã kiểm chứng với @nestjs/cli 11.x. Ba đặc tính của CLI mà script này xử lý:
#   1. `nest new --directory` nhận đường dẫn TƯƠNG ĐỐI so với cwd (đường dẫn tuyệt đối
#      sẽ bị nối vào cwd và tạo cây thư mục lạ).
#   2. `nest generate app|library` KHÔNG có cờ --skip-install và KHÔNG có cờ --prefix.
#   3. `nest generate library` bắt buộc hỏi prefix qua prompt; chạy trong môi trường
#      không phải TTY sẽ lỗi "must have required property 'prefix'".
#      => dùng `script` để cấp pty nếu có, không thì để người dùng tự nhấn Enter,
#         rồi chuẩn hoá mọi alias về @lib/ ở bước 5 nên câu trả lời là gì cũng được.
set -euo pipefail

WORKSPACE_NAME="ecom-saga"
APPS=(api-gateway order-service payment-service inventory-service notification-service analytics-service)
LIBS=(kafka outbox observability common)
LIB_PREFIX="@lib"
TMP_DIR=".nest-tmp"

info() { printf '\n\033[36m==> %s\033[0m\n' "$1"; }

if [ -f nest-cli.json ]; then
  echo "nest-cli.json đã tồn tại — workspace đã được scaffold, không chạy lại."
  echo "Thêm service mới thì dùng: nest generate app <ten-service>"
  exit 0
fi

command -v nest >/dev/null 2>&1 || { echo "Thiếu Nest CLI. Chạy scripts/00-prereqs.sh trước."; exit 1; }
[ -d .claude ] || { echo "Không thấy .claude/ — hãy chạy script từ thư mục gốc project."; exit 1; }

# --- 1. Tạo workspace vào thư mục tạm rồi merge vào chỗ hiện tại -----------
# 'nest new' yêu cầu thư mục đích trống, mà gốc project đã có .claude/, docs/, README.md.
info "Tạo workspace $WORKSPACE_NAME"
rm -rf "$TMP_DIR"
nest new "$WORKSPACE_NAME" \
  --directory "$TMP_DIR" \
  --package-manager npm \
  --skip-git \
  --skip-install \
  --strict

info "Merge source vào thư mục hiện tại (giữ nguyên README.md của bạn)"
for entry in "$TMP_DIR"/* "$TMP_DIR"/.[!.]*; do
  [ -e "$entry" ] || continue
  case "$(basename "$entry")" in
    README.md) cp "$entry" "./NEST_README.md" ;;  # giữ bản boilerplate để tham khảo
    *)         cp -R "$entry" "./" ;;
  esac
done
rm -rf "$TMP_DIR"

# --- 2. Sinh apps ----------------------------------------------------------
# Lệnh `nest generate app` ĐẦU TIÊN tự chuyển workspace sang monorepo mode và đẩy
# src/ ở gốc thành apps/<workspace-name>. App đó thừa, xoá ở bước 4.
for app in "${APPS[@]}"; do
  info "nest generate app $app"
  nest generate app "$app"
done

# --- 3. Sinh libs ----------------------------------------------------------
gen_lib() {
  local lib="$1"
  if command -v script >/dev/null 2>&1; then
    # Cấp pty giả để trả lời prompt prefix tự động
    script -qec "nest generate library $lib" /dev/null < <(printf '%s\n' "$LIB_PREFIX") >/dev/null
    echo "  libs/$lib"
  else
    echo "  CLI sẽ hỏi prefix — gõ '$LIB_PREFIX' rồi Enter (gõ gì cũng được, bước 5 sẽ chuẩn hoá)"
    nest generate library "$lib"
  fi
}

for lib in "${LIBS[@]}"; do
  info "nest generate library $lib"
  gen_lib "$lib"
done

# --- 4 & 5. Dọn app thừa + chuẩn hoá alias về @lib ------------------------
info "Dọn app mặc định thừa và chuẩn hoá path alias"
rm -rf "apps/$WORKSPACE_NAME"

node - "$WORKSPACE_NAME" "$LIB_PREFIX" <<'NODE'
const fs = require('fs');
const [dead, prefix] = process.argv.slice(2);

// --- nest-cli.json: bỏ project thừa, trỏ project mặc định sang api-gateway ---
const cfg = JSON.parse(fs.readFileSync('nest-cli.json', 'utf8'));
if (cfg.projects && cfg.projects[dead]) {
  delete cfg.projects[dead];
  console.log(`  nest-cli.json: xoá project "${dead}"`);
}
cfg.root = 'apps/api-gateway';
cfg.sourceRoot = 'apps/api-gateway/src';
if (cfg.compilerOptions) {
  cfg.compilerOptions.tsConfigPath = 'apps/api-gateway/tsconfig.app.json';
}
fs.writeFileSync('nest-cli.json', JSON.stringify(cfg, null, 2) + '\n');

// --- tsconfig.json: mọi lib đều dùng chung prefix, bỏ alias mồ côi ---
const ts = JSON.parse(fs.readFileSync('tsconfig.json', 'utf8'));
const paths = (ts.compilerOptions && ts.compilerOptions.paths) || {};
const nextPaths = {};
for (const [key, value] of Object.entries(paths)) {
  const target = Array.isArray(value) ? value[0] : value;
  if (typeof target === 'string' && target.includes(`apps/${dead}/`)) {
    console.log(`  tsconfig: xoá alias mồ côi "${key}"`);
    continue;
  }
  const normalized =
    typeof target === 'string' && target.startsWith('libs/')
      ? key.replace(/^@[^/]+\//, `${prefix}/`)
      : key;
  if (normalized !== key) console.log(`  tsconfig: ${key} -> ${normalized}`);
  nextPaths[normalized] = value;
}
ts.compilerOptions.paths = nextPaths;
fs.writeFileSync('tsconfig.json', JSON.stringify(ts, null, 2) + '\n');

// --- package.json: jest moduleNameMapper phải khớp alias, nếu không test sẽ vỡ ---
const pkg = JSON.parse(fs.readFileSync('package.json', 'utf8'));
const mapper = (pkg.jest && pkg.jest.moduleNameMapper) || {};
const nextMapper = {};
for (const [key, value] of Object.entries(mapper)) {
  if (typeof value === 'string' && value.includes(`apps/${dead}/`)) continue;
  const normalized =
    typeof value === 'string' && value.includes('/libs/')
      ? key.replace(/^\^@[^/]+\//, `^${prefix}/`)
      : key;
  nextMapper[normalized] = value;
}
if (pkg.jest) pkg.jest.moduleNameMapper = nextMapper;
fs.writeFileSync('package.json', JSON.stringify(pkg, null, 2) + '\n');
console.log(`  package.json: jest moduleNameMapper -> ${Object.keys(nextMapper).length} alias`);
NODE

# --- 6. Thư mục hạ tầng ----------------------------------------------------
mkdir -p infra/grafana/provisioning/datasources
mkdir -p infra/grafana/provisioning/dashboards

info "Xong scaffold"
echo "  apps/ : ${APPS[*]}"
echo "  libs/ : ${LIBS[*]}  (import qua $LIB_PREFIX/<ten>)"
echo
echo "Bước tiếp: bash .claude/skills/setup-kafka-nest/scripts/02-deps.sh"
