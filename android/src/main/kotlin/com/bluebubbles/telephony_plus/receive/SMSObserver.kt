package com.bluebubbles.telephony_plus.receive

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.database.ContentObserver
import android.database.Cursor
import android.database.CursorIndexOutOfBoundsException
import android.net.Uri
import android.os.Handler
import android.os.HandlerThread
import android.os.Looper
import android.os.Process
import android.provider.Telephony
import android.util.Log
import androidx.core.content.ContextCompat
import com.bluebubbles.telephony_plus.query.RecipientQuery
import java.io.FileNotFoundException
import java.nio.ByteBuffer
import java.security.MessageDigest
import java.util.UUID

class SMSObserver(
    val context: Context,
    private val workerHandler: Handler,
    private val workerThread: HandlerThread,
    val listener: (context: Context, message: HashMap<String, Any>) -> Unit,
) : ContentObserver(workerHandler) {

    companion object {
        private const val TAG = "SMSObserver"
        private const val DEBOUNCE_MILLIS = 100L
        private val COMPLETE_CONVERSATIONS_URI = Uri.parse("content://mms-sms/complete-conversations")

        fun init(
            context: Context,
            listener: (context: Context, message: HashMap<String, Any>) -> Unit,
        ): SMSObserver? {
            val appContext = context.applicationContext
            val workerThread = HandlerThread(
                "OpenBubbles-SMSObserver",
                Process.THREAD_PRIORITY_BACKGROUND,
            )
            workerThread.start()
            val observer = SMSObserver(
                appContext,
                Handler(workerThread.looper),
                workerThread,
                listener,
            )

            return try {
                appContext.contentResolver.registerContentObserver(
                    COMPLETE_CONVERSATIONS_URI,
                    true,
                    observer,
                )
                observer
            } catch (e: Exception) {
                Log.w(TAG, "Unable to register SMS observer", e)
                observer.close()
                null
            }
        }
    }

    var lastMms: Pair<Int, Boolean>? = null
    private var lastId: Pair<Int, Boolean>? = null
    private val closeLock = Any()
    private val mainHandler = Handler(Looper.getMainLooper())
    @Volatile
    private var closed = false

    private val processChange = Runnable {
        processLatestChange()
    }

    fun close() {
        synchronized(closeLock) {
            if (closed) return
            closed = true
        }

        workerHandler.removeCallbacksAndMessages(null)
        try {
            context.contentResolver.unregisterContentObserver(this)
        } catch (e: Exception) {
            Log.w(TAG, "Unable to unregister SMS observer", e)
        } finally {
            workerThread.quitSafely()
        }
    }

    override fun onChange(selfChange: Boolean, uri: Uri?) {
        super.onChange(selfChange, uri)

        if (closed || ContextCompat.checkSelfPermission(context, Manifest.permission.READ_SMS) != PackageManager.PERMISSION_GRANTED) {
            return
        }

        // Provider updates often arrive in bursts. Delay the read briefly and replace the
        // queued read so the latest provider row is read once after the burst settles.
        workerHandler.removeCallbacks(processChange)
        workerHandler.postDelayed(processChange, DEBOUNCE_MILLIS)
    }

    private fun processLatestChange() {
        if (closed || ContextCompat.checkSelfPermission(context, Manifest.permission.READ_SMS) != PackageManager.PERMISSION_GRANTED) {
            return
        }

        try {
            val cursor = context.contentResolver.query(
                COMPLETE_CONVERSATIONS_URI,
                arrayOf("ct_t", "_id", "m_type", "type", "body", "address", "thread_id", "date"),
                null,
                null,
                null,
            ) ?: return

            cursor.use { latestCursor ->
                if (!latestCursor.moveToLast()) return@use

                val dataObject = HashMap<String, Any>()
                try {
                    // Read the latest row while the cursor is still open.
                    for (columnName in latestCursor.columnNames) {
                        val index = latestCursor.getColumnIndexOrThrow(columnName)
                        val value: Any? = when (latestCursor.getType(index)) {
                            Cursor.FIELD_TYPE_BLOB -> latestCursor.getBlob(index)
                            Cursor.FIELD_TYPE_FLOAT -> latestCursor.getFloat(index)
                            Cursor.FIELD_TYPE_INTEGER -> latestCursor.getInt(index)
                            Cursor.FIELD_TYPE_STRING -> latestCursor.getString(index)
                            Cursor.FIELD_TYPE_NULL -> null
                            else -> null
                        }
                        if (value != null) {
                            dataObject[columnName] = value
                        }
                    }
                } catch (_: CursorIndexOutOfBoundsException) {
                    return@use
                }

                val isMMS = dataObject["ct_t"] == "application/vnd.wap.multipart.related" ||
                    dataObject["ct_t"] == "application/vnd.wap.multipart.mixed"

                if (lastId?.first == dataObject["_id"] && lastId?.second == isMMS) {
                    return@use
                }
                if (!dataObject.containsKey("_id")) {
                    return@use
                }

                val id = dataObject["_id"] as Int
                val body = ArrayList<HashMap<String, Any>>()
                var isFromMe = false

                if (isMMS) {
                    if (dataObject["m_type"] == 128) {
                        isFromMe = true
                    }

                    val mmsCursor = context.contentResolver.query(
                        Uri.parse("content://mms/part"),
                        null,
                        "${Telephony.Mms.Part.MSG_ID}=${dataObject["_id"]}",
                        null,
                        null,
                    )
                    mmsCursor?.use { partsCursor ->
                        while (partsCursor.moveToNext()) {
                            val mmsDataObject = HashMap<String, Any>()
                            for (columnName in partsCursor.columnNames) {
                                val index = partsCursor.getColumnIndexOrThrow(columnName)
                                val value: Any? = when (partsCursor.getType(index)) {
                                    Cursor.FIELD_TYPE_BLOB -> partsCursor.getBlob(index)
                                    Cursor.FIELD_TYPE_FLOAT -> partsCursor.getFloat(index)
                                    Cursor.FIELD_TYPE_INTEGER -> partsCursor.getInt(index)
                                    Cursor.FIELD_TYPE_STRING -> partsCursor.getString(index)
                                    Cursor.FIELD_TYPE_NULL -> null
                                    else -> null
                                }
                                if (value != null) {
                                    mmsDataObject[columnName] = value
                                }
                            }

                            val bytes: ByteArray = if (mmsDataObject.containsKey("text")) {
                                (mmsDataObject["text"] as String).toByteArray()
                            } else {
                                val partUri = Uri.parse("content://mms/part/${mmsDataObject["_id"]}")
                                try {
                                    context.contentResolver.openInputStream(partUri)?.use { it.readBytes() }
                                        ?: ByteArray(0)
                                } catch (_: FileNotFoundException) {
                                    return
                                }
                            }

                            val md = MessageDigest.getInstance("SHA-256")
                            md.update("$id$isMMS${body.size}".toByteArray())
                            val data = md.digest()
                            val buffer = ByteBuffer.wrap(data)
                            val uuid = UUID(buffer.getLong(), buffer.getLong())

                            val myBody = HashMap<String, Any>()
                            myBody["contentType"] = mmsDataObject["ct"] as String
                            myBody["body"] = bytes
                            myBody["id"] = uuid.toString().uppercase()
                            body.add(myBody)
                        }
                    }

                    val mmsAddrCursor = context.contentResolver.query(
                        Uri.parse("content://mms/${dataObject["_id"]}/addr"),
                        null,
                        "${Telephony.Mms.Addr.MSG_ID}=${dataObject["_id"]} AND ${Telephony.Mms.Addr.TYPE}=137",
                        null,
                        null,
                    )
                    mmsAddrCursor?.use { addressCursor ->
                        while (addressCursor.moveToNext()) {
                            val number = addressCursor.getString(
                                addressCursor.getColumnIndexOrThrow(Telephony.Mms.Addr.ADDRESS),
                            )
                            val contactId = addressCursor.getInt(
                                addressCursor.getColumnIndexOrThrow(Telephony.Mms.Addr.CONTACT_ID),
                            )
                            if (number != null) {
                                dataObject["address"] = number
                            }
                            dataObject["person"] = contactId
                        }
                    }
                } else {
                    if (dataObject["type"] == 2) {
                        isFromMe = true
                    }
                    if (dataObject["body"] == null) {
                        return@use
                    }

                    val md = MessageDigest.getInstance("SHA-256")
                    md.update("$id$isMMS${body.size}".toByteArray())
                    val data = md.digest()
                    val buffer = ByteBuffer.wrap(data)
                    val uuid = UUID(buffer.getLong(), buffer.getLong())

                    val myBody = HashMap<String, Any>()
                    myBody["contentType"] = "text/plain"
                    myBody["id"] = uuid.toString().uppercase()
                    myBody["body"] = (dataObject["body"] as String).toByteArray()
                    body.add(myBody)
                }

                val messageMap = HashMap<String, Any>()
                if (!dataObject.containsKey("address")) {
                    return@use
                }
                messageMap["sender"] = if (isFromMe) "me" else dataObject["address"] as String
                messageMap["body"] = body
                messageMap["thread_id"] = dataObject["thread_id"] as Int

                val conversationCursor = context.contentResolver.query(
                    Uri.parse("content://mms-sms/conversations?simple=true"),
                    arrayOf("_id", "archived", "date", "error", "has_attachment", "message_count", "read", "recipient_ids", "snippet", "snippet_cs", "type"),
                    "_id = ?",
                    arrayOf((dataObject["thread_id"] as Int).toString()),
                    null,
                )
                conversationCursor?.use { conversations ->
                    while (conversations.moveToNext()) {
                        for (columnName in conversations.columnNames) {
                            val index = conversations.getColumnIndexOrThrow(columnName)
                            val value: Any? = when (conversations.getType(index)) {
                                Cursor.FIELD_TYPE_BLOB -> conversations.getBlob(index)
                                Cursor.FIELD_TYPE_FLOAT -> conversations.getFloat(index)
                                Cursor.FIELD_TYPE_INTEGER -> conversations.getInt(index)
                                Cursor.FIELD_TYPE_STRING -> conversations.getString(index)
                                Cursor.FIELD_TYPE_NULL -> null
                                else -> null
                            }
                            if (value != null) {
                                dataObject[columnName] = value
                            }
                        }
                        messageMap["recipients"] = RecipientQuery().query(
                            context,
                            null,
                            dataObject["recipient_ids"] as String,
                        ) ?: emptyList<HashMap<String, Any>>()
                    }
                }

                if (closed) return@use
                if (mainHandler.post {
                        if (!closed) {
                            listener(context, messageMap)
                        }
                    }) {
                    lastId = Pair(id, isMMS)
                }
            }
        } catch (e: Exception) {
            if (!closed) {
                Log.w(TAG, "Failed to process SMS provider change", e)
            }
        }
    }
}
