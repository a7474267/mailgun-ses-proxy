import { MessageSystemAttributeName, ReceiveMessageCommand } from "@aws-sdk/client-sqs"
import { validateAndSend } from "./newsletter-service"
import { QUEUE_URL, sqsClient } from "./aws/awsHelper"
import { processNewsletterEmailEvents } from "./events-service"
import { processSystemEmailEvents } from "./system-email-notification"
import logger from "../lib/core/logger"

const log = logger.child({ service: "backgroundProcess" })

/**
 * How long a newsletter batch stays hidden from other consumers while it is
 * being sent. Sending is one SES request per recipient, so a batch of a few
 * hundred recipients easily takes longer than the previous hard-coded 30s;
 * once the timeout expired the batch was delivered again and sent twice.
 */
const NEWSLETTER_VISIBILITY_TIMEOUT = parseInt(process.env.NEWSLETTER_VISIBILITY_TIMEOUT || "900")

/**
 * Wait time after a failed poll. A single transient error (e.g. DNS
 * EAI_AGAIN for the SQS endpoint) used to reject the whole loop; Next.js
 * swallowed the unhandled rejection, so the process stayed up while the
 * queue was never polled again (events stopped reaching Ghost silently).
 */
const RETRY_DELAY_MS = parseInt(process.env.QUEUE_RETRY_DELAY_MS || "5000")
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

/**
 * Run one poll iteration forever; log and back off on any error instead of
 * letting the loop die.
 */
async function pollForever(name: string, iteration: () => Promise<void>) {
    while (true) {
        try {
            await iteration()
        } catch (e) {
            log.error({ err: e }, `[${name}] poll failed, retrying in ${RETRY_DELAY_MS}ms`)
            await sleep(RETRY_DELAY_MS)
        }
    }
}

/**
 *  This method process all the newsletter messages in the queue
 */
export async function processNewsletterQueue() {
    log.info("[processNewsletterQueue] Processing newsletter queue")
    const input = {
        MessageAttributeNames: ["All"],
        MessageSystemAttributeNames: [MessageSystemAttributeName.SentTimestamp,
        MessageSystemAttributeName.ApproximateReceiveCount],
        QueueUrl: QUEUE_URL.NEWSLETTER,
        VisibilityTimeout: NEWSLETTER_VISIBILITY_TIMEOUT,
        WaitTimeSeconds: 20,
    }
    const command = new ReceiveMessageCommand(input)
    await pollForever("processNewsletterQueue", async () => {
        const { Messages } = await sqsClient().send(command)
        if (Messages && Messages.length > 0) {
            for (const message of Messages) {
                await validateAndSend(message)
            }
        }
    })
}

/**
 * This process newsletter email events
 */
export async function processNewsletterEventsQueue() {
    log.info("[background] Processing newsletter events queue")
    const input = {
        MessageAttributeNames: ["All"],
        MessageSystemAttributeNames: [MessageSystemAttributeName.SentTimestamp],
        QueueUrl: QUEUE_URL.NEWSLETTER_NOTIFICATION,
        VisibilityTimeout: 30,
        WaitTimeSeconds: 20,
    }
    const command = new ReceiveMessageCommand(input)
    await pollForever("processNewsletterEventsQueue", async () => {
        const response = await sqsClient().send(command)
        if (response.Messages) await processNewsletterEmailEvents(response)
    })
}

/**
 * This process system email events
 */
export async function processSystemEventsQueue() {
    log.info("[background] Processing system events queue")
    const input = {
        MessageAttributeNames: ["All"],
        MessageSystemAttributeNames: [MessageSystemAttributeName.SentTimestamp],
        QueueUrl: QUEUE_URL.SYSTEM_NOTIFICATION,
        VisibilityTimeout: 30,
        WaitTimeSeconds: 20,
    }
    const command = new ReceiveMessageCommand(input)
    await pollForever("processSystemEventsQueue", async () => {
        const response = await sqsClient().send(command)
        if (response.Messages) await processSystemEmailEvents(response)
    })
}
