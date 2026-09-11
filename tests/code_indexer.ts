/**
 * code_indexer.ts — 代码库启发式索引演示
 * 
 * 目标：扫描项目代码，提取功能描述，存入 sqlite-vec，
 *       以后可以根据"意图"搜索类似实现。
 * 
 * 用法：
 *   AIKE_LIB_PATH=../aike-sqlite/target/debug 
 *   aike -m code_indexer.ts [项目路径] [命令] [查询]
 * 
 * 示例：
 *   aike -m code_indexer.ts ~/devel/zhuque index
 *   aike -m code_indexer.ts ~/devel/zhuque search "如何实现GC"
 */

import { Database } from "./sqlite.aike";
import * as fs from "fs";
import * as llama from "llama";

// ============================================================================
// 配置
// ============================================================================

const DB_NAME = ".code_index.db";
const SOURCE_EXTENSIONS = [".rs", ".ts", ".js", ".py", ".go", ".c", ".cpp", ".h"];
const SKIP_DIRS = ["node_modules", "target", ".git", "dist", "build", "__pycache__"];

const MODEL_PATH =
  process.env.AIKE_LLAMA_MODEL ??
  "/Users/johnray/workspace/demo_llm/models/qwen35/Qwen3.5-4B-Q4_K_M.gguf";

// ============================================================================
// 嵌入模型初始化
// ============================================================================

console.log(`Loading model: ${MODEL_PATH}`);
const model = new llama.Model(MODEL_PATH);
const engine = llama.Engine.createEngine(model, {
  maxCompletionTokens: 8,
  contextSize: 512,
});

const testVec = engine.embed("test");
const DIM = testVec.length;
console.log(`Embedding dimension: ${DIM}`);

// ============================================================================
// 数据库初始化
// ============================================================================

async function initDatabase(dbPath: string): Promise<Database> {
  const db = new Database(dbPath);
  
  // 文件元数据表
  await db.execute(`
    CREATE TABLE IF NOT EXISTS files (
      id INTEGER PRIMARY KEY,
      path TEXT UNIQUE,
      name TEXT,
      extension TEXT,
      size INTEGER,
      language TEXT
    )
  `);
  
  // 代码块表（向量索引）
  await db.execute(`
    CREATE VIRTUAL TABLE IF NOT EXISTS code_blocks USING vec0(
      id INTEGER PRIMARY KEY,
      file_id INTEGER,
      name TEXT,
      kind TEXT,
      signature TEXT,
      description TEXT,
      code TEXT,
      start_line INTEGER,
      end_line INTEGER,
      embedding float[${DIM}]
    )
  `);
  
  return db;
}

// ============================================================================
// 代码解析（简化版）
// ============================================================================

interface CodeBlock {
  name: string;
  kind: string;
  signature: string;
  description: string;
  code: string;
  startLine: number;
  endLine: number;
}

function parseRustCode(content: string, filePath: string): CodeBlock[] {
  const blocks: CodeBlock[] = [];
  const lines = content.split("\n");
  
  let currentBlock: Partial<CodeBlock> | null = null;
  let braceCount = 0;
  let inBlock = false;
  
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    const lineNum = i + 1;
    
    const funcMatch = line.match(/^(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/);
    if (funcMatch && !inBlock) {
      currentBlock = {
        name: funcMatch[1],
        kind: "function",
        signature: line.trim(),
        startLine: lineNum,
        code: "",
      };
      inBlock = true;
      braceCount = 0;
    }
    
    const structMatch = line.match(/^(?:pub\s+)?struct\s+(\w+)/);
    if (structMatch && !inBlock) {
      currentBlock = {
        name: structMatch[1],
        kind: "struct",
        signature: line.trim(),
        startLine: lineNum,
        code: "",
      };
      inBlock = true;
      braceCount = 0;
    }
    
    if (inBlock && currentBlock) {
      braceCount += (line.match(/{/g) || []).length;
      braceCount -= (line.match(/}/g) || []).length;
      
      currentBlock.code = (currentBlock.code || "") + line + "\n";
      
      if (braceCount <= 0 && currentBlock.code.includes("{")) {
        currentBlock.endLine = lineNum;
        currentBlock.description = generateDescription(currentBlock as CodeBlock, filePath);
        blocks.push(currentBlock as CodeBlock);
        currentBlock = null;
        inBlock = false;
      }
    }
  }
  
  return blocks;
}

function generateDescription(block: CodeBlock, filePath: string): string {
  const fileName = filePath.split("/").pop() || "";
  let desc = "";
  
  if (block.kind === "function") {
    desc = `函数 ${block.name}，位于 ${fileName}。`;
    
    if (block.signature.includes("async")) {
      desc += "这是一个异步函数。";
    }
    if (block.signature.includes("pub")) {
      desc += "这是公开接口。";
    }
    
    const name = block.name.toLowerCase();
    if (name.includes("create") || name.includes("new") || name.includes("build")) {
      desc += "用于创建或构建对象。";
    } else if (name.includes("parse") || name.includes("analyze")) {
      desc += "用于解析或分析数据。";
    } else if (name.includes("execute") || name.includes("run")) {
      desc += "用于执行操作。";
    } else if (name.includes("validate") || name.includes("check")) {
      desc += "用于验证数据。";
    }
  } else if (block.kind === "struct") {
    desc = `结构体 ${block.name}，位于 ${fileName}。`;
    
    const name = block.name.toLowerCase();
    if (name.includes("config") || name.includes("options")) {
      desc += "存储配置信息。";
    } else if (name.includes("state") || name.includes("context")) {
      desc += "管理状态或上下文。";
    } else if (name.includes("error") || name.includes("result")) {
      desc += "表示操作结果或错误。";
    }
  }
  
  return desc;
}

// ============================================================================
// 项目扫描
// ============================================================================

async function scanProject(rootDir: string): Promise<string[]> {
  const files: string[] = [];
  
  async function walkDir(dir: string) {
    const entries = await fs.readDir(dir);
    
    for (const entry of entries) {
      const fullPath = `${dir}/${entry.name}`;
      
      if (entry.isDirectory) {
        if (SKIP_DIRS.includes(entry.name)) continue;
        if (entry.name.startsWith(".")) continue;
        await walkDir(fullPath);
        continue;
      }
      
      if (entry.isFile) {
        const ext = "." + entry.name.split(".").pop();
        if (SOURCE_EXTENSIONS.includes(ext)) {
          files.push(fullPath);
        }
      }
    }
  }
  
  await walkDir(rootDir);
  return files;
}

// ============================================================================
// 索引
// ============================================================================

async function indexFile(
  db: Database, 
  filePath: string, 
  rootDir: string
): Promise<number> {
  const content = await fs.readText(filePath);
  const relativePath = filePath.replace(rootDir + "/", "");
  
  const stat = await fs.stat(filePath);
  const ext = "." + relativePath.split(".").pop();
  const language = ext === ".rs" ? "rust" : 
                   ext === ".ts" ? "typescript" :
                   ext === ".js" ? "javascript" : "unknown";
  
  await db.execute(
    "INSERT OR REPLACE INTO files (path, name, extension, size, language) VALUES (?, ?, ?, ?, ?)",
    relativePath,
    relativePath.split("/").pop() || "",
    ext,
    stat.size,
    language
  );
  
  const fileRow = await db.queryOne<{id: number}>("SELECT id FROM files WHERE path = ?", relativePath);
  if (!fileRow) return 0;
  
  const fileId = fileRow.id;
  
  let blocks: CodeBlock[] = [];
  if (ext === ".rs") {
    blocks = parseRustCode(content, relativePath);
  }
  
  let blockCount = 0;
  for (const block of blocks) {
    const embedText = `${block.kind} ${block.name}: ${block.description}`;
    const embedding = engine.embed(embedText);
    
    await db.execute(
      `INSERT INTO code_blocks 
       (file_id, name, kind, signature, description, code, start_line, end_line, embedding) 
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      fileId,
      block.name,
      block.kind,
      block.signature,
      block.description,
      block.code,
      block.startLine,
      block.endLine,
      JSON.stringify(embedding)
    );
    
    blockCount++;
  }
  
  return blockCount;
}

// ============================================================================
// 搜索
// ============================================================================

interface SearchResult {
  name: string;
  kind: string;
  file_path: string;
  description: string;
  distance: number;
  code_preview: string;
}

async function searchByIntent(
  db: Database, 
  query: string, 
  limit: number = 5
): Promise<SearchResult[]> {
  const queryVec = engine.embed(query);
  
  const results: SearchResult[] = [];
  
  for await (const row of db.query<{
    name: string;
    kind: string;
    file_path: string;
    description: string;
    distance: number;
    code: string;
  }>(
    `SELECT 
       cb.name,
       cb.kind,
       f.path as file_path,
       cb.description,
       cb.distance,
       cb.code
     FROM code_blocks cb
     JOIN files f ON cb.file_id = f.id
     WHERE cb.embedding MATCH ?
     ORDER BY cb.distance
     LIMIT ?`,
    JSON.stringify(queryVec),
    limit
  )) {
    results.push({
      name: row.name,
      kind: row.kind,
      file_path: row.file_path,
      description: row.description,
      distance: row.distance,
      code_preview: row.code.slice(0, 200) + "...",
    });
  }
  
  return results;
}

// ============================================================================
// 主程序
// ============================================================================

function printUsage() {
  console.log(`
代码库启发式索引演示

用法：
  aike -m code_indexer.ts <项目路径> <命令> [参数]

命令：
  index                    索引项目代码
  search <查询>            根据意图搜索代码

示例：
  aike -m code_indexer.ts ~/devel/zhuque index
  aike -m code_indexer.ts ~/devel/zhuque search "如何实现GC"
  `);
}

async function main() {
  const args = process.argv.slice(2);
  
  if (args.length < 2) {
    printUsage();
    process.exit(1);
  }
  
  const projectPath = args[0];
  const command = args[1];
  const dbPath = `${projectPath}/${DB_NAME}`;
  
  if (!(await fs.exists(projectPath))) {
    console.error(`❌ 项目路径不存在: ${projectPath}`);
    process.exit(1);
  }
  
  const db = await initDatabase(dbPath);
  
  try {
    switch (command) {
      case "index": {
        console.log(`🔍 开始索引项目: ${projectPath}`);
        
        const files = await scanProject(projectPath);
        console.log(`📁 找到 ${files.length} 个源码文件`);
        
        let totalBlocks = 0;
        for (let i = 0; i < files.length; i++) {
          const file = files[i];
          const blocks = await indexFile(db, file, projectPath);
          totalBlocks += blocks;
          
          if ((i + 1) % 10 === 0 || i === files.length - 1) {
            console.log(`  [${i + 1}/${files.length}] 已处理 ${file.split("/").pop()}`);
          }
        }
        
        console.log(`\n✅ 索引完成！`);
        console.log(`   文件数: ${files.length}`);
        console.log(`   代码块数: ${totalBlocks}`);
        break;
      }
      
      case "search": {
        const query = args.slice(2).join(" ");
        if (!query) {
          console.error("❌ 请提供搜索查询");
          process.exit(1);
        }
        
        console.log(`🔍 搜索意图: "${query}"`);
        
        const results = await searchByIntent(db, query, 5);
        
        if (results.length === 0) {
          console.log("\n未找到相关代码。请先运行 'index' 命令索引项目。");
        } else {
          console.log(`\n📋 找到 ${results.length} 个相关实现：\n`);
          
          for (let i = 0; i < results.length; i++) {
            const r = results[i];
            console.log(`${i + 1}. ${r.name} (${r.kind})`);
            console.log(`   文件: ${r.file_path}`);
            console.log(`   描述: ${r.description}`);
            console.log(`   相似度: ${(1 - r.distance).toFixed(3)}`);
            console.log(`   代码预览: ${r.code_preview}`);
            console.log("");
          }
        }
        break;
      }
      
      default:
        console.error(`❌ 未知命令: ${command}`);
        printUsage();
        process.exit(1);
    }
  } finally {
    engine.dispose();
    db.close();
  }
}

main().catch(err => {
  console.error("❌ 错误:", err);
  process.exit(1);
});
