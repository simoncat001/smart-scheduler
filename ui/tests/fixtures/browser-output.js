import { mkdir } from "node:fs/promises";
import { join } from "node:path";

export async function saveScreenshot(page, filename, { fullPage = true } = {}) {
  const directory = process.env.WORKFLOW_BROWSER_OUTPUT;
  if (!directory) return;
  await mkdir(directory, { recursive: true });
  await page.screenshot({ path: join(directory, filename), fullPage });
}
