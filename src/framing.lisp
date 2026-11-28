(in-package #:grpc-backend-http2)

;;; Length-prefixed gRPC-over-HTTP/2 frame (gRPC HTTP/2 spec).
;;;   1-byte compressed-flag | 4-byte big-endian length | message octets
;;; Flag 1 = payload is grpc-encoding compressed (gzip/deflate).

(defparameter *grpc-status-names*
  #(:ok :cancelled :unknown :invalid-argument :deadline-exceeded
    :not-found :already-exists :permission-denied :resource-exhausted
    :failed-precondition :aborted :out-of-range :unimplemented
    :internal :unavailable :data-loss :unauthenticated)
  "grpc-status wire integers 0..16 → keywords (no :grpc-status- prefix).")

(defun frame-message (octets &optional compressed)
  "Wrap OCTETS in a 5-byte gRPC prefix. COMPRESSED non-nil sets flag 1."
  (let* ((payload (coerce octets '(vector (unsigned-byte 8))))
         (n (length payload))
         (out (make-array (+ 5 n) :element-type '(unsigned-byte 8))))
    (setf (aref out 0) (if compressed 1 0))
    (setf (aref out 1) (ldb (byte 8 24) n)
          (aref out 2) (ldb (byte 8 16) n)
          (aref out 3) (ldb (byte 8 8) n)
          (aref out 4) (ldb (byte 8 0) n))
    (replace out payload :start1 5)
    out))

(defun %frame-bounds (octets start)
  "Bounds of the gRPC frame at START in OCTETS, an octet vector (adjustable
   with a fill pointer is fine). Incomplete → NIL. Else
   (values payload-start payload-end compressed-p): the payload is
   OCTETS[payload-start, payload-end), and the next frame starts at
   payload-end. No copy: the bounds are valid until OCTETS is next appended
   to (an HTTP/2 body grows, and may move, under the read index)."
  (declare (type fixnum start))
  (let ((end (length octets)))
    (when (< (- end start) 5)
      (return-from %frame-bounds nil))
    (let* ((flag (aref octets start))
           (n (+ (ash (aref octets (+ start 1)) 24)
                 (ash (aref octets (+ start 2)) 16)
                 (ash (aref octets (+ start 3)) 8)
                 (aref octets (+ start 4))))
           (payload-start (+ start 5))
           (payload-end (+ payload-start n)))
      (when (> payload-end end)
        (return-from %frame-bounds nil))
      (values payload-start payload-end (plusp (logand flag 1))))))

(defun %body-octets (octets)
  "OCTETS as an octet vector (NIL → empty). Not copied when it already is one."
  (cond
    ((null octets)
     (make-array 0 :element-type '(unsigned-byte 8)))
    ((typep octets '(vector (unsigned-byte 8))) octets)
    ((and (vectorp octets) (not (stringp octets)))
     (coerce octets '(vector (unsigned-byte 8))))
    (t
     (error 'grpc-protocol:grpc-error
            :status :internal
            :message "gRPC response body must be octets"))))

(defun %unframe-bounds (octets)
  "Bounds of the single gRPC frame in OCTETS: (values buffer payload-start
   payload-end compressed-p). Empty/missing body → an empty payload. Short
   or truncated → GRPC-ERROR :internal."
  (let ((buf (%body-octets octets)))
    (when (zerop (length buf))
      (return-from %unframe-bounds (values buf 0 0 nil)))
    (when (< (length buf) 5)
      (error 'grpc-protocol:grpc-error
             :status :internal
             :message "short grpc frame"))
    (multiple-value-bind (start end compressed) (%frame-bounds buf 0)
      (unless start
        (error 'grpc-protocol:grpc-error
               :status :internal
               :message "truncated grpc frame"))
      (values buf start end compressed))))

(defun unframe-message (octets)
  "Return (values payload compressed-p) from a single gRPC frame.
   Empty/missing body → empty payload. Does not decompress. The payload is a
   fresh copy, safe to keep; the decode path reads the frame in place
   (%UNFRAME-BOUNDS)."
  (multiple-value-bind (buf start end compressed) (%unframe-bounds octets)
    (values (subseq buf start end) compressed)))

(defun unframe-next (octets &key (start 0))
  "Parse one gRPC frame from OCTETS at START.
   Incomplete → (values nil start). Else (values payload next-index compressed-p).
   The payload is a fresh copy; the decode path uses %FRAME-BOUNDS."
  (let ((buf (%body-octets octets)))
    (multiple-value-bind (payload-start payload-end compressed) (%frame-bounds buf start)
      (if payload-start
          (values (subseq buf payload-start payload-end) payload-end compressed)
          (values nil start)))))

(defun concat-frames (payloads)
  "Join PAYLOADS into one request body of gRPC frames: one allocation, each
   payload copied once (#12; framing each and then CONCATENATE copied every
   byte twice). APPLY on a long payload list could also exceed
   CALL-ARGUMENTS-LIMIT."
  (let* ((total (loop for p in payloads sum (+ 5 (length p))))
         (out (make-array total :element-type '(unsigned-byte 8)))
         (i 0))
    (dolist (p payloads out)
      (let ((n (length p)))
        (setf (aref out i) 0
              (aref out (+ i 1)) (ldb (byte 8 24) n)
              (aref out (+ i 2)) (ldb (byte 8 16) n)
              (aref out (+ i 3)) (ldb (byte 8 8) n)
              (aref out (+ i 4)) (ldb (byte 8 0) n))
        (replace out p :start1 (+ i 5))
        (incf i (+ 5 n))))))

(defun grpc-status-code (status)
  "Keyword / integer / digit string → grpc-status wire integer (0..16), else 2."
  (cond
    ((integerp status)
     (if (<= 0 status 16) status 2))
    ((keywordp status)
     (or (position status *grpc-status-names* :test #'eq) 2))
    ((stringp status)
     (grpc-status-code (grpc-status-keyword status)))
    (t 2)))

(defun grpc-status-keyword (value)
  "Coerce a grpc-status header/trailer (integer, digit string, or name) to a keyword."
  (cond
    ((null value) :unknown)
    ((keywordp value) value)
    ((integerp value)
     (if (<= 0 value 16)
         (aref *grpc-status-names* value)
         :unknown))
    ((stringp value)
     (let* ((s (string-trim '(#\Space #\Tab) value))
            (n (ignore-errors (parse-integer s :junk-allowed t))))
       (cond
         ((and n (every #'digit-char-p s))
          (grpc-status-keyword n))
         (t
          (let ((k (intern (string-upcase (substitute #\- #\_ s)) :keyword)))
            (if (find k *grpc-status-names* :test #'eq) k :unknown))))))
    (t :unknown)))

(defun format-grpc-timeout (timeout)
  "gRPC Timeout header: integer seconds → nS; ratio/float → milliseconds (n m)."
  (cond
    ((null timeout) nil)
    ((stringp timeout) timeout)
    ((integerp timeout) (format nil "~DS" timeout))
    ((realp timeout)
     (format nil "~Dm" (max 0 (round (* timeout 1000)))))
    (t nil)))
