/**
 * code_indexer_demo.ts — 代码库启发式索引演示（完整版）
 * 
 * 核心流程：
 *   扫描项目 → 提取代码块 → 生成语义描述 → 嵌入向量 → 存储 → 意图搜索
 * 
 * 用法：
 *   AIKE_LIB_PATH=../aike-sqlite/target/debug \
 *   ../aike/target/debug/aike -m code_indexer_demo.ts ~/devel/zhuque index
 *   
 *   AIKE_LIB_PATH=../aike-sqlite/target/debug \
 *   ../aike/target/debug/aike -m code_indexer_demo.ts ~/devel/zhuque search "创建对象实例"
 */

import { Database } from "./sqlite.aike";
import * as fs from "fs";
import * as llama from "llama";

// ============================================================================
// 配置
// ============================================================================

const MODEL_PATH = "/Users/johnray/workspace/demo_llm/models/qwen35/Qwen3.5-4B-Q4_K_M.gguf";
const SKIP_DIRS = ["node_modules", "target", ".git", "dist", "build"];
const PROJECT_PATH = process.argv[2] || "~/devel/zhuque";
const DB_PATH = `${PROJECT_PATH}/.code_index.db`;

// ============================================================================
// 嵌入模型初始化
// ============================================================================

console.log(`Loading model: ${MODEL_PATH}`);
const model = new llama.Model(MODEL_PATH);
const engine = llama.Engine.createEngine(model, {
  maxCompletionTokens: 8,
  contextSize: 512,
});

const DIM = engine.embed("test").length;
console.log(`Embedding dimension: ${DIM}`);

// ============================================================================
// LLM 客户端（用于生成语义描述）
// ============================================================================
// 
// 【生产环境启用】
// 用 LLM 读代码，生成"这段代码做什么"的自然语言描述
// 这比启发式规则准确得多
//
// import { LlmClient } from "ai";
// 
// const llm = new LlmClient({
//   baseUrl: process.env.LLM_BASE_URL || "http://localhost:11434/v1",
//   apiKey: process.env.LLM_API_KEY || "ollama",
//   model: process.env.LLM_MODEL || "qwen3:latest",
//   maxTokens: 200,
//   timeout: 30,
// });
// 
// /**
//  * 用 LLM 生成代码块的语义描述
//  * 
//  * 输入：函数名、签名、代码内容
//  * 输出：这段代码做什么的自然语言描述
//  */
// async function generateDescriptionWithLLM(
//   name: string,
//   kind: string,
//   signature: string,
//   code: string,
//   filePath: string
// ): Promise<string> {
//   const prompt = `你是一个代码分析专家。请用一句话描述以下代码的功能。
// 
// 文件: ${filePath}
// 类型: ${kind}
// 名称: ${name}
// 签名: ${signature}
// 
// 代码:
// \`\`\`
// ${code.slice(0, 1000)}
// \`\`\`
// 
// 要求：
// 1. 用中文回答
// 2. 只输出一句话描述，不要解释
// 3. 描述要具体，说明这段代码"做什么"，而不是"怎么做"
// 4. 例如："解析 JSON 字符串并返回解析后的对象"
// 
// 描述：`;
// 
//   const response = await llm.chatOnce({
//     messages: [{ role: "user", content: prompt }],
//   });
// 
//   return response.choices[0]?.message?.content?.trim() || 
//          generateDescriptionFallback(name, kind, signature);
// }
// 
// /**
//  * 用 LLM 生成模块级的功能描述
//  * 
//  * 这比函数级更高级：描述整个模块解决什么问题
//  */
// async function generateModuleDescription(
//   moduleName: string,
//   functions: Array<{name: string, description: string}>,
//   filePath: string
// ): Promise<string> {
//   const funcList = functions.map(f => `- ${f.name}: ${f.description}`).join("\n");
//   
//   const prompt = `你是一个代码架构专家。请描述以下模块的功能。
// 
// 模块: ${moduleName}
// 文件: ${filePath}
// 包含的函数:
// ${funcList}
// 
// 要求：
// 1. 用中文回答
// 2. 描述这个模块"解决什么问题"
// 3. 说明它的"设计意图"和"使用场景"
// 4. 例如："这个模块实现了 JWT 认证流程，包括登录、注册、token 刷新"
// 
// 描述：`;
// 
//   const response = await llm.chatOnce({
//     messages: [{ role: "user", content: prompt }],
//   });
// 
//   return response.choices[0]?.message?.content?.trim() || moduleName;
// }

// ============================================================================
// 启发式描述生成（演示用，生产环境用 LLM）
// ============================================================================

/**
 * 启发式描述生成（简化版）
 * 
 * 生产环境应该用 LLM 替代
 */
function generateDescriptionFallback(
  name: string,
  kind: string,
  signature: string
): string {
  let desc = `${kind} ${name}`;
  
  const nameLower = name.toLowerCase();
  
  // 根据函数名推断功能
  if (nameLower.includes("create") || nameLower.includes("new") || nameLower.includes("build")) {
    desc += "，用于创建或构建对象";
  } else if (nameLower.includes("parse") || nameLower.includes("analyze")) {
    desc += "，用于解析或分析数据";
  } else if (nameLower.includes("execute") || nameLower.includes("run")) {
    desc += "，用于执行操作";
  } else if (nameLower.includes("validate") || nameLower.includes("check")) {
    desc += "，用于验证数据";
  } else if (nameLower.includes("transform") || nameLower.includes("convert")) {
    desc += "，用于转换数据格式";
  } else if (nameLower.includes("error") || nameLower.includes("throw")) {
    desc += "，用于处理错误情况";
  }
  
  // 根据签名推断特性
  if (signature.includes("async")) {
    desc += "，是异步操作";
  }
  if (signature.includes("pub")) {
    desc += "，是公开接口";
  }
  
  return desc;
}

/**
 * 统一的描述生成入口
 * 
 * 生产环境：启用 LLM 版本
 * 演示环境：使用启发式版本
 */
function generateDescription(
  name: string,
  kind: string,
  signature: string,
  code: string,
  filePath: string
): string {
  // 【生产环境】调用 LLM
  // return await generateDescriptionWithLLM(name, kind, signature, code, filePath);
  
  // 【演示环境】使用启发式
  return generateDescriptionFallback(name, kind, signature);
}

// ============================================================================
// 数据库初始化
// ============================================================================

const db = new Database(DB_PATH);

// 创建代码块表（如果不存在）
try {
  await db.execute(`
    CREATE VIRTUAL TABLE code_blocks USING vec0(
      id INTEGER PRIMARY KEY,
      file_path TEXT,
      name TEXT,
      kind TEXT,
      description TEXT,
      code TEXT,
      embedding float[${DIM}]
    )
  `);
  console.log("Created new code_blocks table");
} catch (e) {
  console.log("Using existing code_blocks table");
}

// ============================================================================
// 项目扫描
// ============================================================================

async function scanRustFiles(dir: string): Promise<string[]> {
  const files: string[] = [];
  const entries = await fs.readDir(dir);
  
  for (const entry of entries) {
    if (entry.isDirectory && !SKIP_DIRS.includes(entry.name) && !entry.name.startsWith(".")) {
      files.push(...await scanRustFiles(`${dir}/${entry.name}`));
    } else if (entry.isFile && entry.name.endsWith(".rs")) {
      files.push(`${dir}/${entry.name}`);
    }
  }
  return files;
}

// ============================================================================
// 代码解析
// ============================================================================

interface CodeBlock {
  name: string;
  kind: string;
  signature: string;
  code: string;
  startLine: number;
  endLine: number;
}

function extractCodeBlocks(content: string, filePath: string): CodeBlock[] {
  const blocks: CodeBlock[] = [];
  const lines = content.split("\n");
  
  let inBlock = false;
  let blockName = "";
  let blockKind = "";
  let blockSignature = "";
  let blockCode = "";
  let braceCount = 0;
  let startLine = 0;
  
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    
    // 检测函数定义
    const funcMatch = line.match(/^(?:pub\s+)?(?:async\s+)?fn\s+(\w+)/);
    if (funcMatch && !inBlock) {
      inBlock = true;
      blockName = funcMatch[1];
      blockKind = "function";
      blockSignature = line.trim();
      blockCode = line + "\n";
      braceCount = 0;
      startLine = i + 1;
    }
    
    // 检测结构体定义
    const structMatch = line.match(/^(?:pub\s+)?struct\s+(\w+)/);
    if (structMatch && !inBlock) {
      inBlock = true;
      blockName = structMatch[1];
      blockKind = "struct";
      blockSignature = line.trim();
      blockCode = line + "\n";
      braceCount = 0;
      startLine = i + 1;
    }
    
    // 追踪代码块
    if (inBlock) {
      braceCount += (line.match(/{/g) || []).length;
      braceCount -= (line.match(/}/g) || []).length;
      
      if (!funcMatch && !structMatch) {
        blockCode += line + "\n";
      }
      
      if (braceCount <= 0 && blockCode.includes("{")) {
        blocks.push({
          name: blockName,
          kind: blockKind,
          signature: blockSignature,
          code: blockCode,
          startLine: startLine,
          endLine: i + 1,
        });
        inBlock = false;
        blockCode = "";
      }
    }
  }
  
  return blocks;
}

// ============================================================================
// 索引
// ============================================================================

async function indexProject(projectPath: string): Promise<void> {
  console.log(`\n🔍 扫描项目: ${projectPath}`);
  const files = await scanRustFiles(projectPath);
  console.log(`📁 找到 ${files.length} 个 Rust 文件\n`);
  
  let totalBlocks = 0;
  
  for (let i = 0; i < Math.min(files.length, 100); i++) {
    const file = files[i];
    const content = await fs.readText(file);
    const relativePath = file.replace(projectPath + "/", "");
    
    const blocks = extractCodeBlocks(content, relativePath);
    
    for (const block of blocks) {
      // 生成语义描述
      const description = generateDescription(
        block.name,
        block.kind,
        block.signature,
        block.code,
        relativePath
      );
      
      // 生成嵌入向量
      const embedText = `${block.kind} ${block.name}: ${description}`;
      const embedding = engine.embed(embedText);
      
      // 存储到数据库
      await db.execute(
        "INSERT INTO code_blocks (file_path, name, kind, description, code, embedding) VALUES (?, ?, ?, ?, ?, ?)",
        relativePath,
        block.name,
        block.kind,
        description,
        block.code.slice(0, 2000),
        JSON.stringify(embedding)
      );
      
      totalBlocks++;
    }
    
    if ((i + 1) % 10 === 0) {
      console.log(`  [${i + 1}/${files.length}] 已处理 ${relativePath.split("/").pop()}`);
    }
  }
  
  console.log(`\n✅ 索引完成！共 ${totalBlocks} 个代码块`);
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

async function searchByIntent(query: string, limit: number = 5): Promise<SearchResult[]> {
  const queryVec = engine.embed(query);
  
  const results: SearchResult[] = [];
  
  for await (const row of db.query<SearchResult>(
    `SELECT 
       name,
       kind,
       file_path,
       description,
       distance,
       code as code_preview
     FROM code_blocks 
     WHERE embedding MATCH ? 
     ORDER BY distance 
     LIMIT ?`,
    JSON.stringify(queryVec),
    limit
  )) {
    results.push({
      ...row,
      code_preview: row.code_preview?.slice(0, 200) + "..." || "",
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
  aike -m code_indexer_demo.ts <项目路径> <命令> [参数]

命令：
  index                    索引项目代码
  search <查询>            根据意图搜索代码

示例：
  aike -m code_indexer_demo.ts ~/devel/zhuque index
  aike -m code_indexer_demo.ts ~/devel/zhuque search "创建对象实例"
  aike -m code_indexer_demo.ts ~/devel/zhuque search "解析JSON"
  aike -m code_indexer_demo.ts ~/devel/zhuque search "内存管理"
  `);
}

async function main() {
  const args = process.argv.slice(2);
  
  if (args.length < 2) {
    printUsage();
    process.exit(1);
  }
  
  const command = args[1];
  
  switch (command) {
    case "index":
      await indexProject(PROJECT_PATH);
      break;
      
    case "search": {
      const query = args.slice(2).join(" ");
      if (!query) {
        console.error("❌ 请提供搜索查询");
        process.exit(1);
      }
      
      console.log(`\n🔍 搜索意图: "${query}"`);
      
      const results = await searchByIntent(query, 5);
      
      if (results.length === 0) {
        console.log("\n未找到结果，请先运行 index 命令");
      } else {
        console.log(`\n📋 找到 ${results.length} 个相关代码块：\n`);
        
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
}

// ============================================================================
// 清理
// ============================================================================

main()
  .then(() => {
    engine.dispose();
    db.close();
    console.log("Done.");
    process.exit(0);
  })
  .catch(err => {
    console.error("❌ 错误:", err);
    engine.dispose();
    db.close();
    process.exit(1);
  });
