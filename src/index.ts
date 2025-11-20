#!/usr/bin/env node

import express, { Request, Response } from "express";
import cors from "cors";
import { randomUUID } from "node:crypto";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { isInitializeRequest } from "@modelcontextprotocol/sdk/types.js";
import fetch from "node-fetch";
import { z } from "zod";
import cron from "node-cron";
import { v4 as uuidv4 } from "uuid";
import fs from "node:fs";
import path from "node:path";
import dotenv from "dotenv";

// Load environment variables
dotenv.config();

// Configuration
const MCP_PORT = process.env.MCP_PORT ? parseInt(process.env.MCP_PORT, 10) : 3002;
const OPENWEATHER_API_KEY = process.env.OPENWEATHER_API_KEY || "";
const OPENWEATHER_BASE_URL = "https://api.openweathermap.org/data/2.5";
const DATA_DIR = path.join(process.cwd(), "data");
const REMINDERS_FILE = path.join(DATA_DIR, "reminders.json");

// Ensure data directory exists
if (!fs.existsSync(DATA_DIR)) {
  fs.mkdirSync(DATA_DIR, { recursive: true });
}

// Types
interface Reminder {
  id: string;
  city: string;
  cronExpression: string;
  includeWeather: boolean;
  includeAirQuality: boolean;
  active: boolean;
  createdAt: string;
  lastRun?: string;
}

interface WeatherData {
  location: string;
  temperature: string;
  feels_like: string;
  description: string;
  humidity: string;
  wind_speed: string;
}

interface AirQualityData {
  location: string;
  air_quality_index: number;
  air_quality_description: string;
  components: Record<string, string>;
}

interface Notification {
  id: string;
  reminderId: string;
  timestamp: string;
  city: string;
  weather?: WeatherData;
  airQuality?: AirQualityData;
  summary: string;
}

// Storage
let reminders: Reminder[] = [];
const scheduledJobs: Map<string, cron.ScheduledTask> = new Map();

// SSE clients for notifications
const sseClients: Set<Response> = new Set();

// Load reminders from file
function loadReminders(): void {
  try {
    if (fs.existsSync(REMINDERS_FILE)) {
      const data = fs.readFileSync(REMINDERS_FILE, "utf-8");
      reminders = JSON.parse(data);
      console.log(`[Reminder] Loaded ${reminders.length} reminders from storage`);
    }
  } catch (error) {
    console.error("[Reminder] Error loading reminders:", error);
    reminders = [];
  }
}

// Save reminders to file
function saveReminders(): void {
  try {
    fs.writeFileSync(REMINDERS_FILE, JSON.stringify(reminders, null, 2));
  } catch (error) {
    console.error("[Reminder] Error saving reminders:", error);
  }
}

// Send notification to all SSE clients
function broadcastNotification(notification: Notification): void {
  const data = JSON.stringify(notification);
  console.log(`[Reminder] Broadcasting notification to ${sseClients.size} clients`);

  for (const client of sseClients) {
    try {
      client.write(`data: ${data}\n\n`);
    } catch (error) {
      console.error("[Reminder] Error sending to client:", error);
      sseClients.delete(client);
    }
  }
}

// Fetch weather data directly from OpenWeather API
async function fetchWeatherData(city: string): Promise<WeatherData | null> {
  if (!OPENWEATHER_API_KEY) {
    console.error("[Reminder] OPENWEATHER_API_KEY is not set");
    return null;
  }

  try {
    const url = `${OPENWEATHER_BASE_URL}/weather?q=${encodeURIComponent(city)}&units=metric&lang=ru&appid=${OPENWEATHER_API_KEY}`;
    const response = await fetch(url);

    if (!response.ok) {
      throw new Error(`API error: ${response.status}`);
    }

    const data = await response.json() as any;

    return {
      location: `${data.name}, ${data.sys.country}`,
      temperature: `${data.main.temp}°C`,
      feels_like: `${data.main.feels_like}°C`,
      description: data.weather[0].description,
      humidity: `${data.main.humidity}%`,
      wind_speed: `${data.wind.speed} м/с`,
    };
  } catch (error) {
    console.error(`[Reminder] Error fetching weather for ${city}:`, error);
    return null;
  }
}

// Fetch air quality data directly from OpenWeather API
async function fetchAirQualityData(city: string): Promise<AirQualityData | null> {
  if (!OPENWEATHER_API_KEY) {
    console.error("[Reminder] OPENWEATHER_API_KEY is not set");
    return null;
  }

  try {
    // First get coordinates
    const geoUrl = `http://api.openweathermap.org/geo/1.0/direct?q=${encodeURIComponent(city)}&limit=1&appid=${OPENWEATHER_API_KEY}`;
    const geoResponse = await fetch(geoUrl);
    const geoData = await geoResponse.json() as any[];

    if (!geoData || geoData.length === 0) {
      throw new Error(`City "${city}" not found`);
    }

    const { lat, lon, name, country } = geoData[0];

    // Get air quality
    const aqUrl = `${OPENWEATHER_BASE_URL}/air_pollution?lat=${lat}&lon=${lon}&appid=${OPENWEATHER_API_KEY}`;
    const aqResponse = await fetch(aqUrl);
    const aqData = await aqResponse.json() as any;

    const aqiDescriptions: Record<number, string> = {
      1: "Хорошее",
      2: "Удовлетворительное",
      3: "Умеренное",
      4: "Плохое",
      5: "Очень плохое",
    };

    const aqi = aqData.list[0].main.aqi;
    const components = aqData.list[0].components;

    return {
      location: `${name}, ${country}`,
      air_quality_index: aqi,
      air_quality_description: aqiDescriptions[aqi] || "Неизвестно",
      components: {
        pm2_5: `${components.pm2_5} μg/m³`,
        pm10: `${components.pm10} μg/m³`,
        co: `${components.co} μg/m³`,
        no2: `${components.no2} μg/m³`,
        o3: `${components.o3} μg/m³`,
      },
    };
  } catch (error) {
    console.error(`[Reminder] Error fetching air quality for ${city}:`, error);
    return null;
  }
}

// Execute reminder and send notification
async function executeReminder(reminder: Reminder): Promise<void> {
  console.log(`[Reminder] Executing reminder ${reminder.id} for ${reminder.city}`);

  let weather: WeatherData | null = null;
  let airQuality: AirQualityData | null = null;

  if (reminder.includeWeather) {
    weather = await fetchWeatherData(reminder.city);
  }

  if (reminder.includeAirQuality) {
    airQuality = await fetchAirQualityData(reminder.city);
  }

  // Build summary
  const summaryParts: string[] = [];

  if (weather) {
    summaryParts.push(`${weather.location}: ${weather.temperature}, ${weather.description}`);
  }

  if (airQuality) {
    summaryParts.push(`Воздух: ${airQuality.air_quality_description} (AQI: ${airQuality.air_quality_index})`);
  }

  const notification: Notification = {
    id: uuidv4(),
    reminderId: reminder.id,
    timestamp: new Date().toISOString(),
    city: reminder.city,
    weather: weather || undefined,
    airQuality: airQuality || undefined,
    summary: summaryParts.join(" | ") || "Нет данных"
  };

  // Update last run time
  reminder.lastRun = notification.timestamp;
  saveReminders();

  // Broadcast to all connected clients
  broadcastNotification(notification);

  console.log(`[Reminder] Summary: ${notification.summary}`);
}

// Schedule a reminder
function scheduleReminder(reminder: Reminder): void {
  // Cancel existing job if any
  const existingJob = scheduledJobs.get(reminder.id);
  if (existingJob) {
    existingJob.stop();
    scheduledJobs.delete(reminder.id);
  }

  if (!reminder.active) {
    return;
  }

  // Validate cron expression
  if (!cron.validate(reminder.cronExpression)) {
    console.error(`[Reminder] Invalid cron expression: ${reminder.cronExpression}`);
    return;
  }

  // Schedule new job
  const job = cron.schedule(reminder.cronExpression, () => {
    executeReminder(reminder);
  });

  scheduledJobs.set(reminder.id, job);
  console.log(`[Reminder] Scheduled reminder ${reminder.id} with cron: ${reminder.cronExpression}`);
}

// Initialize all reminders on startup
function initializeScheduler(): void {
  loadReminders();
  for (const reminder of reminders) {
    if (reminder.active) {
      scheduleReminder(reminder);
    }
  }
}

// Create MCP server
const createServer = () => {
  const server = new McpServer(
    {
      name: "mcp-reminder-server",
      version: "1.0.0",
    },
    {
      capabilities: {
        tools: {},
      },
    }
  );

  // Tool: Create reminder
  server.tool(
    "create_reminder",
    "Create a scheduled reminder for weather and air quality updates. Uses cron expressions for scheduling.",
    {
      city: z.string().describe("City name for weather data (e.g., 'Moscow', 'London')"),
      interval: z
        .enum(["every_minute", "every_5_minutes", "every_15_minutes", "every_30_minutes", "every_hour", "every_day"])
        .describe("How often to send reminders"),
      includeWeather: z.boolean().default(true).describe("Include current weather in the reminder"),
      includeAirQuality: z.boolean().default(true).describe("Include air quality data in the reminder"),
    },
    {
      title: "Create Weather Reminder",
    },
    async ({ city, interval, includeWeather = true, includeAirQuality = true }) => {
      // Convert interval to cron expression
      const cronExpressions: Record<string, string> = {
        every_minute: "* * * * *",
        every_5_minutes: "*/5 * * * *",
        every_15_minutes: "*/15 * * * *",
        every_30_minutes: "*/30 * * * *",
        every_hour: "0 * * * *",
        every_day: "0 9 * * *", // 9 AM every day
      };

      const cronExpression = cronExpressions[interval];

      const reminder: Reminder = {
        id: uuidv4(),
        city,
        cronExpression,
        includeWeather,
        includeAirQuality,
        active: true,
        createdAt: new Date().toISOString(),
      };

      reminders.push(reminder);
      saveReminders();
      scheduleReminder(reminder);

      return {
        content: [
          {
            type: "text",
            text: JSON.stringify(
              {
                success: true,
                message: `Напоминание создано для ${city}`,
                reminder: {
                  id: reminder.id,
                  city: reminder.city,
                  interval,
                  cronExpression,
                  includeWeather,
                  includeAirQuality,
                },
              },
              null,
              2
            ),
          },
        ],
      };
    }
  );

  // Tool: List reminders
  server.tool(
    "list_reminders",
    "List all active and inactive reminders",
    {},
    {
      title: "List Reminders",
    },
    async () => {
      const remindersList = reminders.map((r) => ({
        id: r.id,
        city: r.city,
        cronExpression: r.cronExpression,
        includeWeather: r.includeWeather,
        includeAirQuality: r.includeAirQuality,
        active: r.active,
        createdAt: r.createdAt,
        lastRun: r.lastRun,
      }));

      return {
        content: [
          {
            type: "text",
            text: JSON.stringify(
              {
                total: remindersList.length,
                active: remindersList.filter((r) => r.active).length,
                reminders: remindersList,
              },
              null,
              2
            ),
          },
        ],
      };
    }
  );

  // Tool: Delete reminder
  server.tool(
    "delete_reminder",
    "Delete a reminder by its ID",
    {
      id: z.string().describe("The ID of the reminder to delete"),
    },
    {
      title: "Delete Reminder",
    },
    async ({ id }) => {
      const index = reminders.findIndex((r) => r.id === id);

      if (index === -1) {
        return {
          content: [
            {
              type: "text",
              text: JSON.stringify({
                success: false,
                message: `Напоминание с ID ${id} не найдено`,
              }),
            },
          ],
        };
      }

      // Stop the scheduled job
      const job = scheduledJobs.get(id);
      if (job) {
        job.stop();
        scheduledJobs.delete(id);
      }

      // Remove from array
      const deleted = reminders.splice(index, 1)[0];
      saveReminders();

      return {
        content: [
          {
            type: "text",
            text: JSON.stringify({
              success: true,
              message: `Напоминание для ${deleted.city} удалено`,
              deletedId: id,
            }),
          },
        ],
      };
    }
  );

  // Tool: Toggle reminder
  server.tool(
    "toggle_reminder",
    "Enable or disable a reminder",
    {
      id: z.string().describe("The ID of the reminder to toggle"),
      active: z.boolean().describe("Whether the reminder should be active"),
    },
    {
      title: "Toggle Reminder",
    },
    async ({ id, active }) => {
      const reminder = reminders.find((r) => r.id === id);

      if (!reminder) {
        return {
          content: [
            {
              type: "text",
              text: JSON.stringify({
                success: false,
                message: `Напоминание с ID ${id} не найдено`,
              }),
            },
          ],
        };
      }

      reminder.active = active;
      saveReminders();
      scheduleReminder(reminder);

      return {
        content: [
          {
            type: "text",
            text: JSON.stringify({
              success: true,
              message: `Напоминание ${active ? "включено" : "выключено"}`,
              reminder: {
                id: reminder.id,
                city: reminder.city,
                active: reminder.active,
              },
            }),
          },
        ],
      };
    }
  );

  // Tool: Test reminder (execute immediately)
  server.tool(
    "test_reminder",
    "Test a reminder by executing it immediately",
    {
      id: z.string().describe("The ID of the reminder to test"),
    },
    {
      title: "Test Reminder",
    },
    async ({ id }) => {
      const reminder = reminders.find((r) => r.id === id);

      if (!reminder) {
        return {
          content: [
            {
              type: "text",
              text: JSON.stringify({
                success: false,
                message: `Напоминание с ID ${id} не найдено`,
              }),
            },
          ],
        };
      }

      // Execute immediately
      await executeReminder(reminder);

      return {
        content: [
          {
            type: "text",
            text: JSON.stringify({
              success: true,
              message: `Тестовое уведомление отправлено для ${reminder.city}`,
            }),
          },
        ],
      };
    }
  );

  return server;
};

// Create Express app
const app = express();
app.use(express.json());
app.use(
  cors({
    origin: "*",
    exposedHeaders: ["Mcp-Session-Id"],
  })
);

// Map to store transports by session ID
const transports: Record<string, StreamableHTTPServerTransport> = {};

// Health check endpoint
app.get("/health", (_req, res) => {
  res.json({
    status: "ok",
    server: "mcp-reminder-server",
    version: "1.0.0",
    activeReminders: reminders.filter((r) => r.active).length,
    totalReminders: reminders.length,
    connectedClients: sseClients.size,
    apiKeyConfigured: !!OPENWEATHER_API_KEY,
  });
});

// SSE endpoint for notifications
app.get("/notifications", (req: Request, res: Response) => {
  console.log("[Reminder] New SSE client connected");

  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");
  res.setHeader("Access-Control-Allow-Origin", "*");

  // Send initial connection message
  res.write(`data: ${JSON.stringify({ type: "connected", timestamp: new Date().toISOString() })}\n\n`);

  // Add to clients set
  sseClients.add(res);

  // Handle client disconnect
  req.on("close", () => {
    console.log("[Reminder] SSE client disconnected");
    sseClients.delete(res);
  });
});

// MCP POST endpoint
app.post("/mcp", async (req: Request, res: Response) => {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;

  try {
    let transport: StreamableHTTPServerTransport;

    if (sessionId && transports[sessionId]) {
      transport = transports[sessionId];
    } else if (!sessionId && isInitializeRequest(req.body)) {
      transport = new StreamableHTTPServerTransport({
        sessionIdGenerator: () => randomUUID(),
        onsessioninitialized: (sessionId) => {
          console.log(`[MCP] Session initialized: ${sessionId}`);
          transports[sessionId] = transport;
        },
      });

      transport.onclose = () => {
        const sid = transport.sessionId;
        if (sid && transports[sid]) {
          delete transports[sid];
        }
      };

      const server = createServer();
      await server.connect(transport);
      await transport.handleRequest(req, res, req.body);
      return;
    } else {
      res.status(400).json({
        jsonrpc: "2.0",
        error: { code: -32000, message: "Bad Request: No valid session ID" },
        id: null,
      });
      return;
    }

    await transport.handleRequest(req, res, req.body);
  } catch (error) {
    console.error("[MCP] Error:", error);
    if (!res.headersSent) {
      res.status(500).json({
        jsonrpc: "2.0",
        error: { code: -32603, message: "Internal server error" },
        id: null,
      });
    }
  }
});

// MCP GET endpoint (SSE)
app.get("/mcp", async (req: Request, res: Response) => {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;

  if (!sessionId || !transports[sessionId]) {
    res.status(400).send("Invalid or missing session ID");
    return;
  }

  const transport = transports[sessionId];
  await transport.handleRequest(req, res);
});

// MCP DELETE endpoint
app.delete("/mcp", async (req: Request, res: Response) => {
  const sessionId = req.headers["mcp-session-id"] as string | undefined;

  if (!sessionId || !transports[sessionId]) {
    res.status(400).send("Invalid or missing session ID");
    return;
  }

  const transport = transports[sessionId];
  await transport.handleRequest(req, res);
});

// Initialize scheduler and start server
initializeScheduler();

app.listen(MCP_PORT, () => {
  console.log(`\n${"=".repeat(60)}`);
  console.log(`   MCP Reminder Server`);
  console.log(`${"=".repeat(60)}`);
  console.log(` Server URL: http://localhost:${MCP_PORT}`);
  console.log(` Health check: http://localhost:${MCP_PORT}/health`);
  console.log(` Notifications SSE: http://localhost:${MCP_PORT}/notifications`);
  console.log(`\n OpenWeather API: ${OPENWEATHER_API_KEY ? "Configured" : "NOT CONFIGURED"}`);
  console.log(` Active reminders: ${reminders.filter((r) => r.active).length}`);
  console.log(`\n Available tools:`);
  console.log(`   - create_reminder    Create scheduled weather reminder`);
  console.log(`   - list_reminders     List all reminders`);
  console.log(`   - delete_reminder    Delete a reminder`);
  console.log(`   - toggle_reminder    Enable/disable reminder`);
  console.log(`   - test_reminder      Test reminder immediately`);
  console.log(`${"=".repeat(60)}\n`);
});

// Graceful shutdown
process.on("SIGINT", async () => {
  console.log("\n[Reminder] Shutting down...");

  // Stop all scheduled jobs
  for (const [id, job] of scheduledJobs) {
    job.stop();
    console.log(`[Reminder] Stopped job ${id}`);
  }

  // Close all SSE connections
  for (const client of sseClients) {
    client.end();
  }

  // Close all transports
  for (const sessionId in transports) {
    await transports[sessionId].close();
    delete transports[sessionId];
  }

  console.log("[Reminder] Shutdown complete");
  process.exit(0);
});
