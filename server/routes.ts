import type { Express } from "express";
import { createServer, type Server } from "http";
import { WebSocketServer, WebSocket } from "ws";
import { storage } from "./storage";
import { insertMessageSchema, insertUserSchema } from "@shared/schema";
import { z } from "zod";
import multer from "multer";
import path from "path";
import fs from "fs";
import { GoogleGenAI, Modality } from "@google/genai";
import puppeteer from "puppeteer";
import { JSDOM } from "jsdom";

interface ClientInfo {
  userId?: string;
  ws: WebSocket;
}

// Configure multer for file uploads
const uploadDir = path.join(process.cwd(), 'public', 'uploads');
if (!fs.existsSync(uploadDir)) {
  fs.mkdirSync(uploadDir, { recursive: true });
}

// Configure directory for generated images
const generatedImagesDir = path.join(process.cwd(), 'public', 'generated-images');
if (!fs.existsSync(generatedImagesDir)) {
  fs.mkdirSync(generatedImagesDir, { recursive: true });
}

// Initialize Google Gen AI
const genAI = new GoogleGenAI({ apiKey: process.env.GEMINI_API_KEY || '' });

const storage_multer = multer.diskStorage({
  destination: (req, file, cb) => {
    cb(null, uploadDir);
  },
  filename: (req, file, cb) => {
    const uniqueSuffix = Date.now() + '-' + Math.round(Math.random() * 1E9);
    cb(null, file.fieldname + '-' + uniqueSuffix + path.extname(file.originalname));
  }
});

const upload = multer({ 
  storage: storage_multer,
  limits: {
    fileSize: 50 * 1024 * 1024 // 50MB limit
  },
  fileFilter: (req, file, cb) => {
    // Allow images, videos, audio, documents
    const allowedTypes = /jpeg|jpg|png|gif|webp|mp4|mov|avi|mp3|wav|pdf|doc|docx|txt|zip|rar/;
    const extname = allowedTypes.test(path.extname(file.originalname).toLowerCase());
    const mimetype = allowedTypes.test(file.mimetype);
    
    if (extname && mimetype) {
      return cb(null, true);
    } else {
      cb(new Error('Unsupported file type'));
    }
  }
});

export async function registerRoutes(app: Express): Promise<Server> {
  const httpServer = createServer(app);
  const wss = new WebSocketServer({ server: httpServer, path: '/ws' });
  
  const clients = new Map<WebSocket, ClientInfo>();

  // File upload endpoint
  app.post("/api/upload", upload.array('files', 10), (req, res) => {
    try {
      if (!req.files || !Array.isArray(req.files)) {
        return res.status(400).json({ error: "No files uploaded" });
      }

      const fileInfos = req.files.map(file => ({
        filename: file.filename,
        originalName: file.originalname,
        size: file.size,
        mimetype: file.mimetype,
        url: `/uploads/${file.filename}`
      }));

      res.json({ files: fileInfos });
    } catch (error) {
      res.status(500).json({ error: "File upload failed" });
    }
  });

  // API Routes
  app.get("/api/users", async (req, res) => {
    try {
      const users = await storage.getAllUsers();
      res.json(users);
    } catch (error) {
      res.status(500).json({ error: "Failed to fetch users" });
    }
  });

  app.post("/api/users", async (req, res) => {
    try {
      const userData = insertUserSchema.parse(req.body);
      const user = await storage.createUser(userData);
      res.json(user);
    } catch (error) {
      res.status(500).json({ error: "Failed to create user" });
    }
  });

  app.delete("/api/clear", async (req, res) => {
    try {
      await storage.clearAll();
      res.json({ message: "All data cleared" });
    } catch (error) {
      res.status(500).json({ error: "Failed to clear data" });
    }
  });

  app.get("/api/messages", async (req, res) => {
    try {
      const limit = req.query.limit ? parseInt(req.query.limit as string) : 50;
      const chatType = (req.query.chatType as string) || "general";
      const userId = req.query.userId as string;
      const messages = await storage.getMessages(limit, chatType, userId);
      res.json(messages);
    } catch (error) {
      res.status(500).json({ error: "Failed to fetch messages" });
    }
  });

  app.post("/api/messages", async (req, res) => {
    try {
      const messageData = insertMessageSchema.parse(req.body);
      const isAiActive = req.body.isAiActive !== false; // Default to true for backwards compatibility
      const chatType = messageData.chatType || "general";
      const message = await storage.createMessage(messageData);
      
      const messageWithUser = {
        ...message,
        user: message.userId ? await storage.getUser(message.userId) : undefined,
      };

      // Broadcast user message to all clients immediately
      broadcast({
        type: "message",
        data: messageWithUser,
      });

      // Return HTTP response immediately so UI updates
      res.json(messageWithUser);

      // Determine if AI should respond based on chat type and activation status
      const shouldCallAI = !messageData.isAI && (
        (chatType === "private") || // Always respond in private chats
        (chatType === "general" && isAiActive) // Respond in general chat only if AI is active
      );
      
      // Process AI response asynchronously after sending HTTP response
      if (shouldCallAI) {
        setImmediate(async () => {
          try {
            await callQwenAPI(messageData.content, messageData.chatType || 'general', messageData.privateChatUserId || undefined);
          } catch (aiError) {
            console.error("Error generating AI response:", aiError);
          }
        });
      }
    } catch (error) {
      console.error("Error creating message:", error);
      res.status(500).json({ error: "Failed to create message" });
    }
  });

  // WebSocket handling
  wss.on('connection', (ws) => {
    clients.set(ws, { ws });

    ws.on('message', async (data) => {
      try {
        const message = JSON.parse(data.toString());
        const clientInfo = clients.get(ws);

        switch (message.type) {
          case 'auth':
            if (clientInfo) {
              clientInfo.userId = message.userId;
              await storage.updateUserOnlineStatus(message.userId, true);
              
              // Broadcast user online status
              broadcast({
                type: "user_status",
                data: { userId: message.userId, isOnline: true },
              });
            }
            break;

          case 'typing':
            if (clientInfo?.userId) {
              await storage.updateMessageTyping(clientInfo.userId, message.isTyping);
              
              // Broadcast typing status to other clients
              broadcastToOthers(ws, {
                type: "typing",
                data: { 
                  userId: clientInfo.userId, 
                  isTyping: message.isTyping,
                  user: await storage.getUser(clientInfo.userId)
                },
              });
            }
            break;
        }
      } catch (error) {
        console.error("WebSocket message error:", error);
      }
    });

    ws.on('close', async () => {
      const clientInfo = clients.get(ws);
      if (clientInfo?.userId) {
        await storage.updateUserOnlineStatus(clientInfo.userId, false);
        
        // Broadcast user offline status
        broadcast({
          type: "user_status",
          data: { userId: clientInfo.userId, isOnline: false },
        });
      }
      clients.delete(ws);
    });
  });

  function broadcast(message: any) {
    clients.forEach((clientInfo) => {
      if (clientInfo.ws.readyState === WebSocket.OPEN) {
        clientInfo.ws.send(JSON.stringify(message));
      }
    });
  }

  function broadcastToOthers(sender: WebSocket, message: any) {
    clients.forEach((clientInfo, ws) => {
      if (ws !== sender && clientInfo.ws.readyState === WebSocket.OPEN) {
        clientInfo.ws.send(JSON.stringify(message));
      }
    });
  }

  async function callQwenAPI(prompt: string, chatType?: string, privateChatUserId?: string): Promise<string> {
    try {
      // Clean the prompt by removing @ai mentions first
      const cleanPrompt = prompt.replace(/@ai\s*/gi, '').trim();
      
      // Check if this is an image generation request
      if (isImageRequest(cleanPrompt)) {
        console.log('🎨 Image generation request detected');
        // Call image generation function asynchronously
        generateImageWithGemini(cleanPrompt, chatType, privateChatUserId);
        return 'Начинаю генерировать изображение... 🎨';
      }

      // Check if this is an image editing request
      if (isImageEditRequest(cleanPrompt)) {
        console.log('✏️ Image editing request detected');
        // Find the last image to edit
        const lastImageUrl = await getLastImageFromMessages(chatType || 'general', privateChatUserId);
        
        if (lastImageUrl) {
          console.log(`🖼️ Found image to edit: ${lastImageUrl}`);
          // Call image editing function asynchronously
          editImageWithGemini(cleanPrompt, lastImageUrl, chatType, privateChatUserId);
          return 'Редактирую изображение... ✏️';
        } else {
          console.log('❌ No image found for editing');
          return 'Я не нашел изображений для редактирования в недавних сообщениях. Пожалуйста, сначала создайте или загрузите изображение, а затем попросите меня его отредактировать.';
        }
      }

      // Check if this is a web search request
      if (isWebSearchRequest(cleanPrompt)) {
        console.log('🔍 Web search request detected');
        // Call smart cascading web search function asynchronously
        smartWebSearch(cleanPrompt, chatType, privateChatUserId);
        return 'Ищу актуальную информацию... 🔍';
      }
      
      const apiKey = process.env.OPENROUTER_API_KEY || "";
      const modelName = 'qwen/qwen3-235b-a22b:free';
      
      console.log(`🤖 AI Request: Using model ${modelName}`);
      console.log(`🤖 User prompt: "${cleanPrompt}"`);
      
      if (!apiKey) {
        return "Извините, но я не настроен для ответов прямо сейчас. Пожалуйста, обратитесь к администратору по поводу конфигурации API ключа.";
      }

      
      const response = await fetch('https://openrouter.ai/api/v1/chat/completions', {
        method: 'POST',
        headers: {
          'Authorization': `Bearer ${apiKey}`,
          'Content-Type': 'application/json',
          'HTTP-Referer': 'http://localhost:5000',
          'X-Title': 'BMGBRAND Chat'
        },
        body: JSON.stringify({
          model: 'qwen/qwen3-235b-a22b:free',
          messages: [
            {
              role: 'system',
              content: 'Вы - Booomerangs AI, полезный помощник, интегрированный в приложение командного чата BMGBRAND Chat. Предоставляйте краткие, профессиональные ответы, подходящие для рабочей среды. Отвечайте кратко и по существу, если не просят подробных объяснений. Отвечайте на русском языке.'
            },
            {
              role: 'user',
              content: cleanPrompt
            }
          ],
          max_tokens: 300,
          temperature: 0.6,
          stream: true
        })
      });

      if (!response.ok) {
        const errorText = await response.text();
        console.error(`OpenRouter API error: ${response.status} - ${errorText}`);
        throw new Error(`OpenRouter API error: ${response.status}`);
      }

      console.log(`📥 Response status: ${response.status}`);
      console.log(`📥 Content-Type: ${response.headers.get('content-type')}`);
      
      // Create AI message placeholder first
      const aiMessage = await storage.createMessage({
        content: '',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      // Broadcast empty AI message first
      broadcast({
        type: "message",
        data: {
          ...aiMessage,
          user: undefined,
        },
      });

      // Handle streaming response
      if (!response.body) {
        console.error('❌ No response body');
        throw new Error('No response body');
      }

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      let fullResponse = '';
      let chunkCount = 0;

      console.log(`📡 Starting to read streaming response...`);

      try {
        while (true) {
          const { done, value } = await reader.read();
          
          if (done) {
            console.log(`✅ Stream completed. Total chunks: ${chunkCount}`);
            break;
          }

          chunkCount++;
          const chunk = decoder.decode(value, { stream: true });
          const lines = chunk.split('\n').filter(line => line.trim() !== '');

          for (const line of lines) {
            if (line.startsWith('data: ')) {
              const jsonStr = line.slice(6);
              
              if (jsonStr === '[DONE]') {
                continue;
              }

              try {
                const data = JSON.parse(jsonStr);
                const content = data.choices?.[0]?.delta?.content || '';
                
                if (content) {
                  fullResponse += content;
                  
                  // Update message in storage
                  await storage.updateMessage(aiMessage.id, { content: fullResponse });
                  
                  // Broadcast updated message
                  broadcast({
                    type: "message_update",
                    data: {
                      id: aiMessage.id,
                      content: fullResponse,
                      isComplete: false
                    },
                  });
                }
              } catch (parseError) {
                console.error('❌ Error parsing streaming data:', parseError);
              }
            }
          }
        }
      } finally {
        reader.releaseLock();
      }

      // Final broadcast with complete message
      broadcast({
        type: "message_update",
        data: {
          id: aiMessage.id,
          content: fullResponse,
          isComplete: true
        },
      });

      console.log(`🎯 Final AI Response (${modelName}): "${fullResponse}"`);
      return fullResponse;

    } catch (error) {
      console.error("🚨 OpenRouter API error:", error);
      return "У меня сейчас технические трудности. Попробуйте через момент, или свяжитесь с командой напрямую, если это срочно.";
    }
  }

  // Function to detect image generation requests
  function isImageRequest(prompt: string): boolean {
    const imageKeywords = [
      // Русские команды
      'создай изображение', 'создай изображения', 'сгенерируй изображение', 'сгенерируй изображения', 'нарисуй', 'создай картинку', 'создай картинки',
      'сделай изображение', 'покажи картинку', 'визуализируй', 'изобрази',
      'создай фото', 'нарисуй мне', 'создай арт', 'сгенерируй картинку',
      'покажи как выглядит', 'сделай рисунок', 'создай дизайн', 'нарисуй картинку',
      // English commands
      'generate image', 'create image', 'draw', 'make picture', 
      'show me image', 'visualize', 'create art', 'design',
      'illustrate', 'render', 'make drawing', 'create photo'
    ];
    
    const lowerPrompt = prompt.toLowerCase();
    console.log(`🔍 Checking if "${lowerPrompt}" is image request...`);
    const isMatch = imageKeywords.some(keyword => lowerPrompt.includes(keyword.toLowerCase()));
    console.log(`🔍 Image request detected: ${isMatch}`);
    return isMatch;
  }

  // Function to detect image editing requests
  function isImageEditRequest(prompt: string): boolean {
    const editKeywords = [
      // Русские команды редактирования
      'измени', 'поменяй', 'замени', 'добавь', 'убери', 'удали',
      'сделай', 'покрась', 'перекрась', 'изменить цвет', 'изменить размер',
      'отредактируй', 'исправь', 'улучши', 'модифицируй',
      'сделай больше', 'сделай меньше', 'поверни', 'переверни',
      // English commands
      'edit', 'change', 'modify', 'add', 'remove', 'delete',
      'make', 'color', 'recolor', 'change color', 'resize',
      'fix', 'improve', 'adjust', 'transform'
    ];
    
    const lowerPrompt = prompt.toLowerCase();
    console.log(`🔍 Checking if "${lowerPrompt}" is image edit request...`);
    const isMatch = editKeywords.some(keyword => lowerPrompt.includes(keyword.toLowerCase()));
    console.log(`🔍 Image edit request detected: ${isMatch}`);
    return isMatch;
  }

  // Function to detect web search requests
  function isWebSearchRequest(prompt: string): boolean {
    const searchKeywords = [
      // Русские команды поиска
      'найди', 'найди информацию', 'поищи', 'что такое', 'кто такой', 'где находится',
      'найти', 'поиск', 'погода в', 'новости', 'как дела', 'что происходит',
      'покажи последние', 'актуальная информация', 'свежие новости', 'курс валют',
      'расскажи о', 'информация о', 'данные о', 'статистика', 'о чем',
      'когда произошло', 'где происходит', 'сколько стоит', 'как прошло',
      'договорились', 'встретились', 'подписали', 'объявили', 'решили',
      // English commands  
      'search', 'find', 'what is', 'who is', 'where is', 'how is',
      'look up', 'google', 'tell me about', 'information about',
      'latest news', 'current', 'weather in', 'exchange rate',
      'what happened', 'when did', 'where did', 'how much'
    ];
    
    const lowerPrompt = prompt.toLowerCase();
    console.log(`🔍 Checking if "${lowerPrompt}" is web search request...`);
    
    // Check for keyword matches
    const keywordMatch = searchKeywords.some(keyword => lowerPrompt.includes(keyword.toLowerCase()));
    
    // Also check for question patterns that likely need web search
    const questionPatterns = [
      'о чем.*договорились',
      'о чём.*договорились',
      'договорились',
      'где.*встретились', 
      'когда.*произошло',
      'что.*случилось',
      'как.*прошло',
      'сколько.*стоит',
      'кто.*выиграл',
      'what.*happened',
      'when.*did',
      'where.*did',
      'how.*went'
    ];
    
    const patternMatch = questionPatterns.some(pattern => {
      if (pattern.includes('.*')) {
        const regex = new RegExp(pattern, 'i');
        return regex.test(lowerPrompt);
      } else {
        return lowerPrompt.includes(pattern);
      }
    });
    
    // Additional simple checks for current events questions
    const currentEventIndicators = [
      lowerPrompt.includes('трамп') || lowerPrompt.includes('trump'),
      lowerPrompt.includes('путин') || lowerPrompt.includes('putin'),
      lowerPrompt.includes('президент') || lowerPrompt.includes('president'),
      lowerPrompt.includes('встреча') || lowerPrompt.includes('meeting'),
      lowerPrompt.includes('саммит') || lowerPrompt.includes('summit')
    ];
    
    const currentEventMatch = currentEventIndicators.some(indicator => indicator);
    
    const isMatch = keywordMatch || patternMatch || currentEventMatch;
    
    console.log(`🔍 Web search request detected: ${isMatch} (keywords: ${keywordMatch}, patterns: ${patternMatch}, currentEvents: ${currentEventMatch})`);
    return isMatch;
  }

  // Function to find the last image in messages
  async function getLastImageFromMessages(chatType: string = 'general', privateChatUserId?: string): Promise<string | null> {
    try {
      const messages = await storage.getMessages(50, chatType, privateChatUserId);
      
      // Find the most recent message with image attachments
      for (let i = messages.length - 1; i >= 0; i--) {
        const message = messages[i];
        if (message.attachments && message.attachments.length > 0) {
          for (const attachment of message.attachments) {
            if (attachment.includes('/generated-images/') || attachment.includes('/uploads/')) {
              console.log(`🖼️ Found last image: ${attachment}`);
              return attachment;
            }
          }
        }
      }
      
      console.log('❌ No images found in recent messages');
      return null;
    } catch (error) {
      console.error('❌ Error finding last image:', error);
      return null;
    }
  }

  // Function to edit image using Google Gemini
  async function editImageWithGemini(prompt: string, imageUrl: string, chatType?: string, privateChatUserId?: string): Promise<void> {
    try {
      const apiKey = process.env.GEMINI_API_KEY || "";
      
      if (!apiKey) {
        console.error('❌ GEMINI_API_KEY not found');
        
        const errorMessage = await storage.createMessage({
          content: 'Извините, но редактирование изображений сейчас недоступно. Обратитесь к администратору для настройки API ключа Gemini.',
          userId: undefined,
          isAI: true,
          isTyping: false,
          chatType: chatType || 'general',
          privateChatUserId: privateChatUserId,
        });
        
        broadcast({
          type: "message",
          data: { ...errorMessage, user: undefined },
        });
        return;
      }

      console.log(`✏️ Editing image with Gemini: "${prompt}" for image: ${imageUrl}`);
      
      const aiMessage = await storage.createMessage({
        content: '✏️ Редактирую изображение...',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...aiMessage, user: undefined },
      });

      // Read the image file and convert to base64
      const imagePath = path.join(process.cwd(), 'public', imageUrl.replace(/^\//, ''));
      console.log(`📂 Reading image from: ${imagePath}`);
      
      if (!fs.existsSync(imagePath)) {
        throw new Error(`Image file not found: ${imagePath}`);
      }
      
      const imageBuffer = fs.readFileSync(imagePath);
      const imageBase64 = imageBuffer.toString('base64');
      
      // Generate edited image using Gemini with original image as context
      const result = await genAI.models.generateContent({
        model: "gemini-2.0-flash-preview-image-generation",
        contents: [{
          role: "user",
          parts: [
            { text: prompt },
            {
              inlineData: {
                data: imageBase64,
                mimeType: "image/png"
              }
            }
          ]
        }],
        config: {
          responseModalities: [Modality.TEXT, Modality.IMAGE]
        }
      });

      console.log('📥 Gemini edit response received');
      
      const candidates = result.candidates;
      if (!candidates || candidates.length === 0) {
        throw new Error('No candidates returned from Gemini');
      }

      const content = candidates[0].content;
      if (!content || !content.parts) {
        throw new Error('No content parts in response');
      }

      const generatedImagePaths: string[] = [];
      let responseText = 'Вот отредактированное изображение:';

      for (const part of content.parts) {
        if (part.text) {
          responseText = part.text;
        } else if (part.inlineData && part.inlineData.data) {
          const imageBuffer = Buffer.from(part.inlineData.data, 'base64');
          const timestamp = Date.now() + generatedImagePaths.length;
          const filename = `edited_image_${timestamp}.png`;
          const filepath = path.join(generatedImagesDir, filename);
          
          fs.writeFileSync(filepath, imageBuffer);
          const imagePath = `/generated-images/${filename}`;
          generatedImagePaths.push(imagePath);
          console.log(`💾 Edited image saved: ${imagePath}`);
        }
      }

      if (generatedImagePaths.length > 0) {
        const attachmentNames = generatedImagePaths.map(imgPath => path.basename(imgPath));
        const attachmentTypes = generatedImagePaths.map(() => 'image/png');
        
        await storage.updateMessage(aiMessage.id, {
          content: responseText,
          attachments: generatedImagePaths,
          attachmentTypes: attachmentTypes,
          attachmentNames: attachmentNames
        });

        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText,
            attachments: generatedImagePaths,
            attachmentTypes: attachmentTypes,
            attachmentNames: attachmentNames,
            isComplete: true
          },
        });
        
        console.log('✅ Image editing completed successfully');
      } else {
        await storage.updateMessage(aiMessage.id, {
          content: responseText || 'Извините, не удалось отредактировать изображение.'
        });

        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText || 'Извините, не удалось отредактировать изображение.',
            isComplete: true
          },
        });
      }
      
    } catch (error) {
      console.error('🚨 Gemini image editing error:', error);
      
      const errorMessage = await storage.createMessage({
        content: 'Извините, произошла ошибка при редактировании изображения. Попробуйте еще раз или обратитесь к администратору.',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...errorMessage, user: undefined },
      });
    }
  }

  // Smart cascading web search: Crawl4AI → DuckDuckGo → Google
  async function smartWebSearch(prompt: string, chatType?: string, privateChatUserId?: string): Promise<void> {
    try {
      console.log(`🚀 Starting smart web search for: "${prompt}"`);
      
      const aiMessage = await storage.createMessage({
        content: '🔍 Ищу актуальную информацию...',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...aiMessage, user: undefined },
      });

      let result = '';
      let searchSource = '';

      try {
        // Level 1: Try Crawl4AI for fresh browser-like data
        console.log('🚀 Trying Crawl4AI...');
        result = await searchWithCrawl4AI(prompt);
        
        if (result && result.length > 100) {
          searchSource = 'Crawl4AI (свежие данные)';
          console.log(`✅ Crawl4AI successful: ${result.length} characters`);
        } else {
          throw new Error('Crawl4AI returned insufficient data');
        }
      } catch (crawl4aiError) {
        console.log(`⚠️ Crawl4AI failed: ${(crawl4aiError as Error).message}`);
        
        try {
          // Level 2: Fall back to DuckDuckGo
          console.log('🦆 Trying DuckDuckGo...');
          result = await searchWithDuckDuckGo(prompt);
          
          if (result && result.length > 50) {
            searchSource = 'DuckDuckGo (быстрый поиск)';
            console.log(`✅ DuckDuckGo successful: ${result.length} characters`);
          } else {
            throw new Error('DuckDuckGo returned insufficient data');
          }
        } catch (duckduckgoError) {
          console.log(`⚠️ DuckDuckGo failed: ${(duckduckgoError as Error).message}`);
          
          // Level 3: Final fallback to Google Custom Search
          console.log('🔍 Trying Google Custom Search...');
          result = await searchWithGoogle(prompt);
          searchSource = 'Google (полный поиск)';
          console.log(`✅ Google successful: ${result.length} characters`);
        }
      }

      // Update message with result
      const finalContent = result || 'Извините, не удалось найти информацию по вашему запросу. Попробуйте переформулировать вопрос.';
      const contentWithSource = `${finalContent}\n\n*Источник: ${searchSource}*`;

      await storage.updateMessage(aiMessage.id, {
        content: contentWithSource
      });

      broadcast({
        type: "message_update",
        data: {
          id: aiMessage.id,
          content: contentWithSource,
          isComplete: true
        },
      });
      
      console.log('✅ Smart web search completed successfully');
      
    } catch (error) {
      console.error('🚨 Smart web search error:', error);
      
      const errorMessage = await storage.createMessage({
        content: 'Извините, произошла ошибка при поиске информации. Попробуйте переформулировать запрос или повторить попытку позже.',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...errorMessage, user: undefined },
      });
    }
  }

  // Function to search using Crawl4AI (browser-like scraping)
  async function searchWithCrawl4AI(query: string): Promise<string> {
    let browser = null;
    
    try {
      console.log(`🚀 Crawl4AI searching for: "${query}"`);
      
      // Launch headless browser with minimal stable configuration
      browser = await puppeteer.launch({
        headless: true,
        args: [
          // Essential flags for Replit containers
          '--no-sandbox',
          '--disable-setuid-sandbox', 
          '--disable-dev-shm-usage',
          '--disable-gpu',
          '--no-zygote',
          '--single-process',
          
          // Prevent crashes and timeouts
          '--disable-web-security',
          '--disable-features=VizDisplayCompositor',
          '--disable-extensions',
          '--disable-default-apps',
          '--no-first-run'
        ],
        timeout: 30000,
        protocolTimeout: 30000,
        dumpio: true // Enable logging for debugging
      });
      
      const page = await browser.newPage();
      
      // Configure page with extended timeouts
      await page.setDefaultTimeout(30000);
      await page.setDefaultNavigationTimeout(30000);
      
      // Set user agent to avoid detection
      await page.setUserAgent('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36');
      
      // Set viewport to reduce memory usage
      await page.setViewport({ width: 1024, height: 768 });
      
      // Search on a popular Russian news site for current events
      const searchSites = [
        `https://yandex.ru/search/?text=${encodeURIComponent(query)}`,
        `https://www.google.com/search?q=${encodeURIComponent(query)}`,
        `https://duckduckgo.com/?q=${encodeURIComponent(query)}`
      ];
      
      let bestResult = '';
      
      for (const searchUrl of searchSites) {
        try {
          console.log(`🔗 Trying URL: ${searchUrl}`);
          
          // Navigate with robust error handling and retries
          let navigationSuccess = false;
          let attempts = 0;
          const maxAttempts = 2;
          
          while (!navigationSuccess && attempts < maxAttempts) {
            try {
              attempts++;
              console.log(`📍 Navigation attempt ${attempts} for ${searchUrl}`);
              
              await page.goto(searchUrl, { 
                waitUntil: 'networkidle0',
                timeout: 25000 
              });
              
              navigationSuccess = true;
              console.log(`✅ Navigation successful on attempt ${attempts}`);
              
            } catch (navError) {
              console.log(`⚠️ Navigation attempt ${attempts} failed: ${(navError as Error).message}`);
              
              if (attempts >= maxAttempts) {
                throw navError;
              }
              
              // Wait before retry
              await new Promise(resolve => setTimeout(resolve, 2000));
            }
          }
          
          // Wait for dynamic content
          await new Promise(resolve => setTimeout(resolve, 3000));
          
          // Extract text content with improved selectors
          const textContent = await page.evaluate(() => {
            // Remove scripts, styles, and ads
            const elementsToRemove = document.querySelectorAll(
              'script, style, noscript, iframe, .ads, .advertising, .sidebar, .navigation, .menu, .header, .footer'
            );
            elementsToRemove.forEach(el => el.remove());
            
            // Enhanced selectors for different search engines
            const contentSelectors = [
              // Yandex selectors
              '.OrganicTitle', '.OrganicText', '.organic__text', '.serp-item__text',
              '.search-result__content', '.serp-item .organic__text',
              
              // Google selectors  
              '.g .VwiC3b', '.g .s', '.g .IsZvec', '.MjjYud .VwiC3b', '.yuRUbf .VwiC3b',
              '.BNeawe', '.aCOpRe', '.BNeawe.s3v9rd', 
              
              // DuckDuckGo selectors
              '.result .result-snippet', '.web-result__info', '.result__body',
              '.result-title', '.result-snippet',
              
              // Universal selectors
              'h3', '.title', '.headline', '.snippet', '.description', '.summary'
            ];
            
            let content = '';
            let processedUrls = new Set();
            
            // Try each selector and collect unique content
            for (const selector of contentSelectors) {
              const elements = document.querySelectorAll(selector);
              elements.forEach(el => {
                const text = el.textContent?.trim();
                if (text && text.length > 30 && text.length < 500) {
                  // Check if we haven't seen this content before
                  const contentHash = text.substring(0, 50);
                  if (!processedUrls.has(contentHash)) {
                    processedUrls.add(contentHash);
                    content += text + '\n\n';
                  }
                }
              });
              
              if (content.length > 800) break; // Enough content collected
            }
            
            // If we still don't have enough content, try broader search
            if (content.length < 200) {
              const broadSelectors = ['p', 'div', 'span'];
              for (const selector of broadSelectors) {
                const elements = document.querySelectorAll(selector);
                Array.from(elements).slice(0, 10).forEach(el => {
                  const text = el.textContent?.trim();
                  if (text && text.length > 50 && text.length < 300) {
                    const contentHash = text.substring(0, 50);
                    if (!processedUrls.has(contentHash)) {
                      processedUrls.add(contentHash);
                      content += text + '\n\n';
                    }
                  }
                });
                
                if (content.length > 500) break;
              }
            }
            
            return content.trim();
          });
          
          if (textContent && textContent.length > bestResult.length) {
            bestResult = textContent;
            console.log(`📄 Extracted ${textContent.length} characters from ${searchUrl}`);
          }
          
          if (bestResult.length > 500) break; // Good enough result found
          
        } catch (siteError) {
          console.log(`⚠️ Failed to scrape ${searchUrl}: ${(siteError as Error).message}`);
          continue;
        }
      }
      
      if (bestResult.length > 50) {
        // Clean up the result
        const cleanResult = bestResult
          .replace(/\s+/g, ' ')
          .replace(/\n\s*\n/g, '\n')
          .slice(0, 1500)
          .trim();
        
        return cleanResult;
      } else {
        throw new Error('No sufficient content found');
      }
      
    } catch (error) {
      console.error(`🚨 Crawl4AI error: ${(error as Error).message}`);
      throw error;
    } finally {
      if (browser) {
        await browser.close();
      }
    }
  }

  // Function to search using DuckDuckGo API (backup)
  async function searchWithDuckDuckGo(query: string): Promise<string> {
    try {
      console.log(`🦆 DuckDuckGo searching for: "${query}"`);
      
      // Try multiple DuckDuckGo approaches
      const searchMethods = [
        // Method 1: Simple HTML scraping of search results
        async () => {
          const searchUrl = `https://html.duckduckgo.com/html/?q=${encodeURIComponent(query)}`;
          
          const controller = new AbortController();
          const timeoutId = setTimeout(() => controller.abort(), 8000);
          
          const response = await fetch(searchUrl, {
            headers: {
              'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
              'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
              'Accept-Language': 'ru-RU,ru;q=0.8,en-US;q=0.5,en;q=0.3'
            },
            signal: controller.signal
          });
          
          clearTimeout(timeoutId);
          
          if (!response.ok) {
            throw new Error(`DuckDuckGo HTML error: ${response.status}`);
          }

          const html = await response.text();
          
          // Extract search results from HTML with better patterns
          const results: Array<{title: string, url: string, snippet?: string}> = [];
          
          // Multiple regex patterns for different DuckDuckGo layouts
          const patterns = [
            // Standard result links
            /<a[^>]*class="[^"]*result[^"]*"[^>]*href="([^"]*)"[^>]*>\s*([^<]+)\s*<\/a>/gi,
            // Alternative patterns
            /<a[^>]*href="([^"]*)"[^>]*class="[^"]*result[^"]*"[^>]*>\s*([^<]+)\s*<\/a>/gi,
            // Simple links pattern
            /<a[^>]*href="(https?:\/\/[^"]*)"[^>]*>([^<]{10,100})<\/a>/gi
          ];
          
          let match;
          let count = 0;
          
          // Try each pattern to find results
          for (const pattern of patterns) {
            while ((match = pattern.exec(html)) !== null && count < 5) {
              const url = match[1];
              const title = match[2].replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').trim();
              
              // Validate result
              if (title.length > 15 && title.length < 200 && 
                  url.startsWith('http') && 
                  !url.includes('duckduckgo.com') && 
                  !url.includes('javascript:')) {
                
                // Check for duplicates
                const isDuplicate = results.some(r => r.url === url || r.title === title);
                if (!isDuplicate) {
                  results.push({ title, url });
                  count++;
                  console.log(`🔍 Found result: ${title.substring(0, 50)}...`);
                }
              }
            }
            
            if (count >= 3) break; // Enough results found
          }
          
          // Try to extract snippets from the HTML
          const snippetPatterns = [
            /<span[^>]*class="[^"]*snippet[^"]*"[^>]*>([^<]{20,200})<\/span>/gi,
            /<p[^>]*class="[^"]*result[^"]*"[^>]*>([^<]{20,200})<\/p>/gi,
            /<div[^>]*class="[^"]*snippet[^"]*"[^>]*>([^<]{20,200})<\/div>/gi
          ];
          
          for (const snippetPattern of snippetPatterns) {
            let snippetMatch;
            let snippetIndex = 0;
            
            while ((snippetMatch = snippetPattern.exec(html)) !== null && snippetIndex < results.length) {
              if (results[snippetIndex]) {
                const snippet = snippetMatch[1].replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').trim();
                if (snippet.length > 20) {
                  results[snippetIndex].snippet = snippet;
                }
              }
              snippetIndex++;
            }
          }
          
          if (results.length > 0) {
            let responseText = `**Результаты поиска DuckDuckGo:**\n\n`;
            
            results.forEach((result, index) => {
              responseText += `**${index + 1}. ${result.title}**\n`;
              if (result.snippet) {
                responseText += `${result.snippet}\n`;
              }
              responseText += `*Источник: ${result.url}*\n\n`;
            });
            
            return responseText;
          } else {
            throw new Error('No search results found in HTML');
          }
        },

        // Method 2: Instant Answer API (fallback)
        async () => {
          const searchUrl = 'https://api.duckduckgo.com/';
          const searchParams = new URLSearchParams({
            q: query,
            format: 'json',
            no_html: '1',
            skip_disambig: '1',
            safe_search: 'moderate'
          });

          const controller = new AbortController();
          const timeoutId = setTimeout(() => controller.abort(), 10000);
          
          const response = await fetch(`${searchUrl}?${searchParams}`, {
            headers: {
              'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
              'Accept': 'application/json, text/plain, */*',
              'Accept-Language': 'ru-RU,ru;q=0.9,en;q=0.8',
              'Accept-Encoding': 'gzip, deflate, br',
              'Cache-Control': 'no-cache',
              'Pragma': 'no-cache'
            },
            signal: controller.signal
          });
          
          clearTimeout(timeoutId);
          
          if (!response.ok) {
            throw new Error(`DuckDuckGo API error: ${response.status}`);
          }

          const searchData = await response.json();
          let responseText = '';
          
          // Check if there's an instant answer
          if (searchData.Answer && searchData.Answer.trim()) {
            responseText = `**Быстрый ответ:** ${searchData.Answer}\n\n`;
          }
          
          // Check for abstract (summary)
          if (searchData.Abstract && searchData.Abstract.trim()) {
            responseText += `**Краткий обзор:** ${searchData.Abstract}\n\n`;
            if (searchData.AbstractSource) {
              responseText += `*Источник: ${searchData.AbstractSource}*\n\n`;
            }
          }

          // Add definition if available
          if (searchData.Definition && searchData.Definition.trim()) {
            responseText += `**Определение:** ${searchData.Definition}\n\n`;
            if (searchData.DefinitionSource) {
              responseText += `*Источник: ${searchData.DefinitionSource}*\n\n`;
            }
          }

          // Add related topics with more information
          if (searchData.RelatedTopics && searchData.RelatedTopics.length > 0) {
            responseText += `**Связанные темы:**\n`;
            let topicCount = 0;
            for (const topic of searchData.RelatedTopics) {
              if (topic.Text && topic.Text.trim() && topicCount < 5) {
                responseText += `${topicCount + 1}. ${topic.Text}\n`;
                if (topic.FirstURL) {
                  responseText += `   *Источник: ${topic.FirstURL}*\n`;
                }
                topicCount++;
              }
            }
            responseText += '\n';
          }

          // Add infobox data if available
          if (searchData.Infobox && searchData.Infobox.content) {
            responseText += `**Дополнительная информация:**\n`;
            searchData.Infobox.content.slice(0, 3).forEach((info: any, index: number) => {
              if (info.data_type === 'string' && info.value) {
                responseText += `• ${info.label || 'Информация'}: ${info.value}\n`;
              }
            });
            responseText += '\n';
          }

          return responseText.trim();
        }
      ];

      // Try each method
      for (const method of searchMethods) {
        try {
          const result = await method();
          if (result && result.length > 20) {
            console.log(`✅ DuckDuckGo successful: ${result.length} characters`);
            return result;
          }
        } catch (methodError) {
          console.log(`⚠️ DuckDuckGo method failed: ${(methodError as Error).message}`);
          continue;
        }
      }

      throw new Error('No useful data from DuckDuckGo after trying all methods');
      
    } catch (error) {
      console.error(`🚨 DuckDuckGo error: ${(error as Error).message}`);
      throw error;
    }
  }

  // Function to search using Google Custom Search API (special cases)
  async function searchWithGoogle(query: string): Promise<string> {
    try {
      console.log(`🔍 Google Custom Search for: "${query}"`);
      
      const apiKey = process.env.GOOGLE_API_KEY;
      const cx = process.env.GOOGLE_CX;
      
      if (!apiKey || !cx) {
        throw new Error('Google API credentials not found');
      }
      
      const searchUrl = `https://www.googleapis.com/customsearch/v1?key=${apiKey}&cx=${cx}&q=${encodeURIComponent(query)}&num=5`;
      
      const response = await fetch(searchUrl);
      
      if (!response.ok) {
        const errorText = await response.text();
        throw new Error(`Google API error: ${response.status} - ${errorText}`);
      }
      
      const searchData = await response.json();
      
      if (!searchData.items || searchData.items.length === 0) {
        throw new Error('No search results from Google');
      }
      
      let responseText = `**Результаты поиска Google:**\n\n`;
      
      // Process search results
      searchData.items.slice(0, 5).forEach((item: any, index: number) => {
        responseText += `**${index + 1}. ${item.title}**\n`;
        if (item.snippet) {
          responseText += `${item.snippet}\n`;
        }
        if (item.link) {
          responseText += `*Источник: ${item.link}*\n\n`;
        }
      });
      
      return responseText;
      
    } catch (error) {
      console.error(`🚨 Google Custom Search error: ${(error as Error).message}`);
      throw error;
    }
  }

  // Function to search web using DuckDuckGo API (legacy function, keep for compatibility)
  async function searchWebWithDuckDuckGo(prompt: string, chatType?: string, privateChatUserId?: string): Promise<void> {
    try {
      console.log(`🔍 Searching web with DuckDuckGo: "${prompt}"`);
      
      const aiMessage = await storage.createMessage({
        content: '🔍 Ищу в интернете...',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...aiMessage, user: undefined },
      });

      // Search using DuckDuckGo API
      const searchUrl = 'https://api.duckduckgo.com/';
      const searchParams = new URLSearchParams({
        q: prompt,
        format: 'json',
        no_html: '1',
        skip_disambig: '1'
      });

      const response = await fetch(`${searchUrl}?${searchParams}`);
      
      if (!response.ok) {
        throw new Error(`DuckDuckGo API error: ${response.status}`);
      }

      const searchData = await response.json();
      console.log('📥 DuckDuckGo search response received');

      let responseText = '';
      
      // Check if there's an instant answer
      if (searchData.Answer) {
        responseText = `**Быстрый ответ:** ${searchData.Answer}\n\n`;
      }
      
      // Check for abstract (summary)
      if (searchData.Abstract) {
        responseText += `**Краткий обзор:** ${searchData.Abstract}\n\n`;
        if (searchData.AbstractSource) {
          responseText += `*Источник: ${searchData.AbstractSource}*\n\n`;
        }
      }

      // Add definition if available
      if (searchData.Definition) {
        responseText += `**Определение:** ${searchData.Definition}\n\n`;
        if (searchData.DefinitionSource) {
          responseText += `*Источник: ${searchData.DefinitionSource}*\n\n`;
        }
      }

      // Add related topics
      if (searchData.RelatedTopics && searchData.RelatedTopics.length > 0) {
        responseText += `**Связанные темы:**\n`;
        searchData.RelatedTopics.slice(0, 3).forEach((topic: any, index: number) => {
          if (topic.Text) {
            responseText += `${index + 1}. ${topic.Text}\n`;
          }
        });
        responseText += '\n';
      }

      // If no useful data found, provide a general response
      if (!responseText.trim()) {
        responseText = `Я нашел информацию по запросу "${prompt}", но подробных данных в мгновенных ответах нет. Рекомендую уточнить вопрос или попробовать поиск по более конкретным терминам.`;
      }

      await storage.updateMessage(aiMessage.id, {
        content: responseText
      });

      broadcast({
        type: "message_update",
        data: {
          id: aiMessage.id,
          content: responseText,
          isComplete: true
        },
      });
      
      console.log('✅ Web search completed successfully');
      
    } catch (error) {
      console.error('🚨 DuckDuckGo search error:', error);
      
      const errorMessage = await storage.createMessage({
        content: 'Извините, произошла ошибка при поиске в интернете. Попробуйте переформулировать запрос или повторить попытку позже.',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      broadcast({
        type: "message",
        data: { ...errorMessage, user: undefined },
      });
    }
  }

  // Function to generate image using Google Gemini
  async function generateImageWithGemini(prompt: string, chatType?: string, privateChatUserId?: string): Promise<void> {
    try {
      const apiKey = process.env.GEMINI_API_KEY || "";
      
      if (!apiKey) {
        console.error('❌ GEMINI_API_KEY not found');
        
        // Send error message
        const errorMessage = await storage.createMessage({
          content: 'Извините, но генерация изображений сейчас недоступна. Обратитесь к администратору для настройки API ключа Gemini.',
          userId: undefined,
          isAI: true,
          isTyping: false,
          chatType: chatType || 'general',
          privateChatUserId: privateChatUserId,
        });
        
        broadcast({
          type: "message",
          data: { ...errorMessage, user: undefined },
        });
        return;
      }

      console.log(`🎨 Generating image with Gemini: "${prompt}"`);
      
      // Create AI message placeholder for image generation
      const aiMessage = await storage.createMessage({
        content: '🎨 Генерирую изображение...',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });

      // Broadcast loading message
      broadcast({
        type: "message",
        data: { ...aiMessage, user: undefined },
      });

      // Generate image using new Google GenAI library
      const result = await genAI.models.generateContent({
        model: "gemini-2.0-flash-preview-image-generation",
        contents: [{
          role: "user",
          parts: [{ text: prompt }]
        }],
        config: {
          responseModalities: [Modality.TEXT, Modality.IMAGE]
        }
      });

      console.log('📥 Gemini response received');
      
      const candidates = result.candidates;
      if (!candidates || candidates.length === 0) {
        throw new Error('No candidates returned from Gemini');
      }

      const content = candidates[0].content;
      if (!content || !content.parts) {
        throw new Error('No content parts in response');
      }

      const generatedImagePaths: string[] = [];
      let responseText = 'Вот сгенерированные изображения:';

      // Process response parts for both text and images
      for (const part of content.parts) {
        if (part.text) {
          responseText = part.text;
        } else if (part.inlineData && part.inlineData.data) {
          // Save generated image
          const imageBuffer = Buffer.from(part.inlineData.data, 'base64');
          const timestamp = Date.now() + generatedImagePaths.length; // Add index to avoid name collisions
          const filename = `generated_image_${timestamp}.png`;
          const filepath = path.join(generatedImagesDir, filename);
          
          fs.writeFileSync(filepath, imageBuffer);
          const imagePath = `/generated-images/${filename}`;
          generatedImagePaths.push(imagePath);
          console.log(`💾 Image saved: ${imagePath}`);
        }
      }

      // Update message with result
      if (generatedImagePaths.length > 0) {
        const attachmentNames = generatedImagePaths.map(imgPath => path.basename(imgPath));
        const attachmentTypes = generatedImagePaths.map(() => 'image/png');
        
        await storage.updateMessage(aiMessage.id, {
          content: responseText,
          attachments: generatedImagePaths,
          attachmentTypes: attachmentTypes,
          attachmentNames: attachmentNames
        });

        // Broadcast final message with all images
        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText,
            attachments: generatedImagePaths,
            attachmentTypes: attachmentTypes,
            attachmentNames: attachmentNames,
            isComplete: true
          },
        });
        
        console.log('✅ Image generation completed successfully');
      } else {
        // No image generated, update with text response
        await storage.updateMessage(aiMessage.id, {
          content: responseText || 'Извините, не удалось сгенерировать изображение.'
        });

        broadcast({
          type: "message_update",
          data: {
            id: aiMessage.id,
            content: responseText || 'Извините, не удалось сгенерировать изображение.',
            isComplete: true
          },
        });
      }
      
    } catch (error) {
      console.error('🚨 Gemini image generation error:', error);
      
      // Send error message
      const errorMessage = await storage.createMessage({
        content: 'Извините, произошла ошибка при генерации изображения. Попробуйте еще раз или обратитесь к администратору.',
        userId: undefined,
        isAI: true,
        isTyping: false,
        chatType: chatType || 'general',
        privateChatUserId: privateChatUserId,
      });
      
      broadcast({
        type: "message",
        data: { ...errorMessage, user: undefined },
      });
    }
  }

  return httpServer;
}
